# Nori Ethereum→Solana Bridge — Production Deployment Runbook

End-to-end procedure to deploy the ETH→SOL bridge: the Ethereum contracts
(`ethereum/`) and the Solana program (`programs/token`). Numbered steps record
values into the deployment ledger (§8).

---

## 0. Inputs and conventions

| Symbol     | Meaning                                  |
| ---------- | ---------------------------------------- |
| `Operator` | The Ethereum SAFE multisig               |
| `Timelock` | OZ `TimelockController` instance         |
| `EthBridge` | The deployed `NoriTokenBridge.sol` address |
| `EthQueue` | The deployed `NoriProofRequestQueue.sol` address |
| `Program`  | The deployed Solana `token` program id   |

- All `bytes32` values are 0x-prefixed 64 hex characters (big-endian).
- All Ethereum addresses are 0x-prefixed 40 hex characters.
- The Solana bridge state PDA and mint PDA are derived from the program id;
  they are not inputs.

---

## 1. Set up the Ethereum SAFE

Set up a multisig SAFE on the target Ethereum network (mainnet, Sepolia, …).

### Record

- [ ] `OperatorSafeAddress`: `0x...`

> The SAFE is **not** the bridge operator directly — it becomes the proposer
> and executor of the Timelock in §2. The Timelock is the operator.

---

## 2. Deploy `TimelockController` (Ethereum)

```bash
cd ethereum
cp .env.nori-eth-timelock.example .env   # fill in
npm run deploy-timelock
```

Constructor args (from env):

| Param       | Value                                                       |
| ----------- | ----------------------------------------------------------- |
| `minDelay`  | `NORI_ETH_TIMELOCK_MIN_DELAY_SEC` — recommended `172800` (48 h) |
| `proposers` | `NORI_ETH_TIMELOCK_PROPOSERS` — the SAFE                    |
| `executors` | `NORI_ETH_TIMELOCK_EXECUTORS` — the SAFE (or `0x0…0` for permissionless execution) |
| `admin`     | `NORI_ETH_TIMELOCK_ADMIN` — omit for `address(0)` (self-administered) |

The task writes `.env.nori-eth-timelock` with the deployed address.

### Record

- [ ] `TimelockAddress`: `0x...`
- [ ] `TimelockMinDelay`: e.g. `172800`

---

## 3. Deploy the Ethereum contracts

`npm run deploy` (tasks/deploy.ts) deploys **two** contracts in one run and
wires them together:

1. `NoriProofRequestQueue` — args: `bridgeOperator`, `feeRecipient`, `proofRequestQueueFeeWei`
2. `NoriTokenBridge` — args: `(_bridgeOperator, _proofQueueAddr, _feeRecipient)`

### Required env

```bash
ETH_NETWORK=<network>
ETH_PRIVATE_KEY=<deployer key>
ETH_RPC_URL=<rpc url>

# Operator → the Timelock from §2, not the SAFE
NORI_ETH_BRIDGE_OPERATOR_ADDRESS=<TimelockAddress>

# Fee config (optional)
NORI_ETH_BRIDGE_FEE_RECIPIENT_ADDRESS=<treasury or unset>
NORI_ETH_BRIDGE_LOCK_FEE_RATE=<e.g. 500 = 0.5%>
NORI_ETH_BRIDGE_PROOF_REQUEST_QUEUE_FEE_WEI=<wei, multiple of 1e12>
```

### Run

```bash
cd ethereum
npm run deploy
```

Addresses are written to `.env.nori-eth-token-bridge`.

### Record

- [ ] `EthQueue`: `0x...` (`NORI_ETH_PROOF_QUEUE_ADDRESS`)
- [ ] `EthBridge`: `0x...` (`NORI_ETH_TOKEN_BRIDGE_ADDRESS`)

### Verify

```bash
cast call <EthBridge> "bridgeOperator()(address)"     # == TimelockAddress
cast call <EthBridge> "proofQueue()(address)"         # == EthQueue
cast call <EthBridge> "feeRecipient()(address)"
```

`EthBridge` and `EthQueue` are the `eth_token_bridge_address` and
`eth_proof_queue_address` for the Solana `initialize` in §6.

---

## 4. Record bridge integrity constants

Fixed by the [nori-bridge-head](https://github.com/Nori-zk/nori-bridge-head)
circuit build, not generated at deploy. Pull them from the build that produced
the SP1 vkey and freeze them.

### Record

- [ ] `noriBridgeVk` (bytes32) — SP1 vkey hash of the bridge-head program
- [ ] `initialVerifiedStateRoot` (bytes32) — execution state root at the chosen start block
- [ ] `initialStoreHash` (bytes32) — Helios store input hash at the start point
- [ ] `initialQueueCursor` (u64) — `0` if the queue is fresh; otherwise the
      queue's settled cursor at the start point

---

## 5. Build and deploy the Solana program

```bash
cargo build-sbf --tools-version v1.58 --arch v3 --manifest-path programs/token/Cargo.toml   # npm run build:program
solana program deploy target/deploy/token.so   # --url per target cluster
```

> Use the Agave 4.x CLI (tested with 4.4.2) for both commands. The program
> is built for SBPF v3: devnet and testnet refuse to deploy v0, v1 and v2
> programs (SIMD-0500), mainnet accepts v3, and `cargo build-sbf` still
> defaults to v0. A 3.x CLI refuses to deploy a v3 ELF. Check what a cluster
> accepts with `solana feature status --url <cluster> --display-all | grep
> SBPF`; the CLI must be at least as new as the cluster to list every
> feature.

Deploy with the key that will send `initialize` in §6: only the program's
upgrade authority can initialize. `solana program deploy` makes the
configured keypair the upgrade authority unless `--upgrade-authority` names
another. Do not deploy with `--final` before §6: a program without an
upgrade authority can never be initialized.

A bridge state written by a build before the 400-byte layout does not load
with this program; such a deployment needs a fresh program id (#15).

### Record

- [ ] `Program`: the deployed program id
- [ ] `ProgramSoSha256`: sha256 of the deployed `.so`
- [ ] `UpgradeAuthority`: the program's upgrade authority pubkey

The program id is also the derive base for the state PDA (`[b"STATE"]`) and
mint PDA (`[b"NETH"]`) — record the derived addresses after §6.

---

## 6. Initialize the Solana bridge state

One `initialize` call creates the state PDA and the SPL mint (6 decimals,
mint & freeze authority = state PDA) and pins the integrity constants.

Init values (`NoriSolTokenBridgeInit`):

| Field                          | Source                    |
| ------------------------------ | ------------------------- |
| `verified_state_root`          | §4 `initialVerifiedStateRoot` |
| `latest_helios_store_input_hash` | §4 `initialStoreHash`   |
| `eth_proof_queue_address`      | §3 `EthQueue`             |
| `eth_token_bridge_address`     | §3 `EthBridge`            |
| `latest_head`                  | beacon slot at the start point — the first `update` must resume from it |
| `queue_cursor`                 | §4 `initialQueueCursor`   |

Only the program's upgrade authority can send `initialize`; the program
refuses any other payer with `NotUpgradeAuthority` (6017). The payer becomes
`authority` in the stored state, which controls the vkey and its own
handover (§6a). `update` stays permissionless (only a valid proof matters).

Every `update` whose batch drains at least one proof request creates a
proof queue batch account (`[b"PROOF_QUEUE_BATCH", index]`, 64 bytes), and
the `update` payer funds its rent exemption (~0.0013 SOL) on top of the
transaction fee. Updates with empty batches pay only the fee. Keep the
submitter's payer keypair (`SOLANA_PAYER_KEYPAIR_PATH`) funded for this.

Send it with `nori-cli` from the repo root. With `--proof`, the store hash,
queue address, `latest_head` and `queue_cursor` come from the first `update`
proof's input side, and the CLI checks that the proof's vkey matches the
`nori_bridge_vk` `initialize` pins; without `--proof`, pass all six fields
(`--latest-helios-store-input-hash`, `--eth-proof-queue-address`,
`--latest-head`, `--queue-cursor`).

```bash
cargo run -p nori-cli -- initialize \
    --url <rpc-url> \
    --keypair <upgrade-authority.json> \
    --proof <first-update-proof.json> \
    --verified-state-root <initialVerifiedStateRoot> \
    --eth-token-bridge-address <EthBridge> \
    --dry-run   # remove to send; asks for confirmation unless --yes
```

`--url`, `--keypair` and `--program-id` fall back to
`SOLANA_RPC_NETWORK_URL`, `SOLANA_PAYER_KEYPAIR_PATH` and
`NORI_SOL_TOKEN_PROGRAM_ID` (a `.env` in the working directory is read);
`--program-id` defaults to the program's declared id. The CLI refuses when no
executable program is at the program id, the state PDA already exists, or
`--keypair` is not the program's upgrade authority, and prints the state and
mint PDAs, the init values and the tx signature for the record below.

When the bridge head service reads its start position from the bridge
state, initialize from an nbhead cold start instead of a proof:
`scripts/init-bridge.sh` runs nbhead with the mock prover until it prints its
cold start (slot and store hash), derives the verified state root for that
slot (from Glamsterdam on, the parent of the block the slot's bid builds,
which is nbhead's input block), defaults the queue cursor to the queue head,
shows the dry run, asks, sends, and prints `show-state`:

```bash
scripts/init-bridge.sh \
    --url <rpc-url> --keypair <upgrade-authority.json> [--program-id <id>] \
    --beacon <beacon-api> --eth-rpc <execution-rpc> \
    --queue-address <EthQueue> --bridge-address <EthBridge> \
    --nbhead <nori-bridge-head>/target/release/nbhead --nbhead-env <nbhead .env>
    # or --slot <N> --store-hash <0x..> for a cold start you already have
```

Start the bridge head service soon after: its first proof has to reach the
current head from the initialized slot within one sync committee period
(~27 h).

Then record the vkey the deployed build pinned. `initialize` writes
nori-elf's vkey as compiled into the `.so`; nori-elf is a git dependency on
a moving branch, so read it from the chain, not from the source:

```bash
cargo run -p nori-cli -- show-state --url <rpc-url>
```

### Record

- [ ] Initialize tx signature
- [ ] State PDA, mint PDA addresses
- [ ] `nori_bridge_vk` and `authority` from `show-state`
- [ ] Submitter payer pubkey and its funding source

---

## 6a. Authority and vkey rotation

The stored `authority` can change the vkey `update` verifies against
(`nori_bridge_vk`) and hand itself to another key. Nothing else in the
state changes: head, roots, cursors and addresses stay as they are.

| Step | Command | Signer |
| ---- | ------- | ------ |
| Read vkey, authority, upgrade authority, pending | `show-state` | none |
| Propose a vkey | `propose-vk --vk <HEX32>` or `propose-vk --proof <proof.json>` | `authority` |
| Propose and execute in one transaction | `propose-vk ... --execute` | `authority` |
| Execute the pending vkey | `execute-vk` | `authority` |
| Drop the pending vkey | `cancel-vk` | `authority` |
| Name the next authority | `transfer-authority --new-authority <PUBKEY>` | `authority` |
| Take over the authority | `accept-authority` | pending authority |

`show-state` takes `--url` and `--program-id`. The other commands take
`--url`, `--keypair`, `--program-id` (same fallbacks as `initialize`),
`--dry-run` and `--yes`; each prints the state and the action and refuses
locally when the signer is not the (pending) authority.

```bash
# rotate to the vkey of a proof made by the new ELF
cargo run -p nori-cli -- propose-vk \
    --url <rpc-url> \
    --keypair <authority.json> \
    --proof <proof-from-new-elf.json> \
    --execute \
    --dry-run   # remove to send; asks for confirmation unless --yes

# hand over the authority: two steps
cargo run -p nori-cli -- transfer-authority --new-authority <PUBKEY> \
    --url <rpc-url> --keypair <authority.json>
cargo run -p nori-cli -- accept-authority \
    --url <rpc-url> --keypair <new-authority.json>
```

Rules:

- `execute-vk` is allowed from the proposal time plus
  `VK_UPDATE_DELAY_SECS` (`constants.rs`). It is `0`, so propose and execute
  can share a transaction. A proposal keeps the activation time computed
  when it was proposed.
- A second proposal is refused (`VkUpdateAlreadyPending`, 6020) until the
  first is cancelled.
- A new `transfer-authority` replaces the pending one. The handover takes
  effect only when the pending key signs `accept-authority`, which also
  drops any vkey the old authority left pending: the new authority starts
  with nothing pending and proposes again if it wants that vkey.

Trust:

- Whoever holds `authority` can make the program accept any proof: the same
  trust as the upgrade authority today.
- The upgrade authority and `authority` are separate keys after
  `initialize`. Moving one does not move the other.

Rotating the vkey, in order:

1. Build the prover on the new ELF and get its vkey (or one proof from it).
2. Switch the prover to the new ELF at the moment `execute-vk` lands.
   Proofs made under the old vkey are refused afterwards (the submitter
   reports `ProofRejected` with the bridge's vkey), and the submitter
   service acknowledges and discards a proof whose submit failed (#16).
3. The first proof under the new vkey must still chain from the current
   head and store hash; the continuity checks in `update` do not change.
4. Record the new vkey with `show-state`.

A new SP1 circuit or verifier version also needs a program upgrade: the
Groth16 verifier is compiled into the program (sp1-solana); the vkey only
names the SP1 program it accepts proofs from.

Follow-up, not done: hand `authority` to a multisig, and a non-zero
`VK_UPDATE_DELAY_SECS`.

---

## 7. Post-deploy hardening

1. **Timelock admin**: confirm
   `TimelockController.hasRole(DEFAULT_ADMIN_ROLE, <SAFE>)` is `false` and the
   contract is self-administered (automatic if `admin = address(0)` in §2).
2. **Dry-run the SAFE → Timelock → bridge path**: schedule a no-op admin call
   (e.g. set the lock fee rate to its current value) through the Timelock
   before any value flows.
3. **First proof end-to-end**: submit one `update` carrying a real
   nori-bridge-head proof, then one `mint` against a real deposit, on a
   testnet before mainnet.
4. **Archive env outputs**: `.env.nori-eth-token-bridge`,
   `.env.nori-eth-timelock`, program id, and the §4 constants go in the
   deployment ledger (no secrets).

---

## 8. Final ledger (fill in)

| Field                          | Value |
| ------------------------------ | ----- |
| Network (Ethereum)             |       |
| Cluster (Solana)               |       |
| Deploy date (UTC)              |       |
| `OperatorSafeAddress`          |       |
| `TimelockAddress`              |       |
| Timelock `minDelay`            |       |
| `EthQueue`                     |       |
| `EthBridge`                    |       |
| Initial `feeRecipient`         |       |
| Initial `lockFeeRate`          |       |
| `noriBridgeVk`                 |       |
| `initialVerifiedStateRoot`     |       |
| `initialStoreHash`             |       |
| `initialQueueCursor`           |       |
| `Program` (program id)         |       |
| Upgrade authority              |       |
| `authority` (bridge state)     |       |
| State PDA / mint PDA           |       |
| Ethereum deploy tx hashes      |       |
| Solana initialize tx signature |       |

---

## Appendix A — Constructor, initialize and authority signatures

```solidity
// ethereum/contracts/NoriTokenBridge.sol
constructor(
    address _bridgeOperator,   // = TimelockAddress (NOT the SAFE directly)
    address _proofQueueAddr,   // = EthQueue (§3)
    address _feeRecipient      // = treasury or address(0) to defer
)

// ethereum/contracts/NoriProofRequestQueue.sol
constructor(
    address _bridgeOperator,   // = TimelockAddress
    address _feeRecipient,     // = treasury or address(0)
    uint256 _proofRequestQueueFeeWei
)
```

```rust
// programs/token/src/state.rs
pub struct NoriSolTokenBridgeInit {
    pub verified_state_root: B256,
    pub latest_helios_store_input_hash: B256,
    pub eth_proof_queue_address: Address,
    pub eth_token_bridge_address: Address,
    pub latest_head: u64,
    pub queue_cursor: u64,
}

// programs/token/src/lib.rs — signer: the stored authority
pub fn propose_vk_update(ctx: Context<AuthorityOnly>, new_vk: Bytes32)
pub fn execute_vk_update(ctx: Context<AuthorityOnly>)
pub fn cancel_vk_update(ctx: Context<AuthorityOnly>)
pub fn transfer_authority(ctx: Context<AuthorityOnly>, new_authority: Pubkey)
// signer: the pending authority
pub fn accept_authority(ctx: Context<AcceptAuthority>)
```

## Appendix B — Open tooling gaps

- [ ] Dry-run script proposing a no-op admin call through the Timelock (§7.2).

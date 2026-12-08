# AGENTS.md — working notes for AI agents

## What this repo is

SDK + on-chain code for the Nori Ethereum→Solana token bridge:

- Users lock ETH in `NoriTokenBridge.sol`; each lock enqueues a storage-proof
  request on `NoriProofRequestQueue.sol`.
- [nori-bridge-head](https://github.com/Nori-zk/nori-bridge-head) (Helios
  light client + SP1) proves Ethereum consensus/execution state and folds
  pending deposits into a Merkle root.
- The Solana program (`programs/token`) verifies SP1 Groth16 proofs via
  [sp1-solana](https://github.com/Nori-zk/sp1-solana) and mints SPL tokens
  against proven deposits.

The `ethereum/` contracts take the Nori bridge's Ethereum-side design as a
baseline, scoped down for this route: one-way, lock only, no unlock path.

## Layout

| Path | Contents |
| --- | --- |
| `ethereum/contracts/` | `NoriTokenBridge.sol`, `NoriProofRequestQueue.sol`, `TimeLockController.sol` (vanilla OZ, for deploys) |
| `ethereum/tasks/` | Hardhat tasks: deploy, deployTimelock, lockTokens, fee admin, previews |
| `ethereum/test/` | Mocha tests (run via Hardhat); `test-vectors/` holds storage-layout vectors shared with the SP1 guest |
| `ethereum/types/ethers-contracts/` | **Generated** by `hardhat compile`; committed after `stabilize-types.mjs` sorts unstable lines. Never hand-edit |
| `programs/token/` | Anchor program: `initialize` (upgrade authority only), `update`, `mint`, the authority instructions (`propose_vk_update`, `execute_vk_update`, `cancel_vk_update`, `transfer_authority`, `accept_authority`) + zero-copy state and append-only proof queue batch PDAs |
| `proof-submitter/` | Client crate: proof-JSON loader + `SolanaProofSubmitter` (RPC `initialize`, `update` and authority sender, bridge state reads) |
| `cli/` | `nori-cli` operator binary on top of `proof-submitter`: `initialize` for an already deployed program (DEPLOYMENT.md §6), `show-state`, and the authority commands `propose-vk`, `execute-vk`, `cancel-vk`, `transfer-authority`, `accept-authority` (§6a) |
| `idl/`, `sdk/src/program/` | **Generated** from `programs/token` by `anchor idl build` and Codama (sdk/README.md "Development"). Never hand-edit; regenerate with the program change |
| `sdk/` | npm `@nori-zk/nori-bridge-solana-sdk`: ystate machines over the connections (reads kept current, sends, the Solana wallet, minting); unit specs in `src/tests/unit/`, specs against a running surfpool in `src/tests/integration/` |
| `nori-hash-utils/` | Workspace crate compiling nori-bridge-head's `nori-hash` (without its default `helios` feature) to WebAssembly with `wasm-bindgen` + `tsify`; `pkg/` is build output |
| `test-utils/` | Surfpool test harness (validator kill-on-drop, funded keypairs, CLI deploy incl. at a given program id, `set_account`/`time_travel` cheatcodes, `send` with compute units and logs, custom error codes); no dependency on `token` or Anchor, so the program's own tests and apps built on it can use it |
| `proof-submitter/example-proofs/` | Four chained SP1 Groth16 proofs (no deposits) used by the test suites; `pre-hashfix/` holds four from the previous proving program (another vkey) for the vkey rotation test |
| `scripts/init-bridge.sh` | Initializes a deployed program from an nbhead cold start (no proof): derives the verified state root, defaults the queue cursor to the queue head, dry run, asks, sends (DEPLOYMENT.md §6) |
| `DEPLOYMENT.md` | Production runbook (Safe → Timelock → ETH contracts → Solana program) |
| `DEVELOPMENT_GUIDE.md` | Toolchain setup (Solana CLI, Anchor, Surfpool) |

## Commands that work today

```bash
cd ethereum
npm ci
npm test                    # ETH_NETWORK=hardhat hardhat test → 126 passing
npm run typecheck           # tsc --noEmit → clean
npm run build               # compile + stabilize-types + tsc -p tsconfig.package.json

cd ..   # repo root
cargo build-sbf --tools-version v1.58 --arch v3 --manifest-path programs/token/Cargo.toml   # → target/deploy/token.so
cargo test                # surfpool suites (needs surfpool + solana CLI on PATH)
cargo run -p nori-cli -- initialize --help   # one-off initialize of a deployed program
cargo run -p nori-cli -- show-state --help   # vkey, authority, upgrade authority, pending
cargo run -p nori-cli -- propose-vk --help   # likewise execute-vk, cancel-vk, transfer-authority, accept-authority
cargo clippy --workspace --all-targets   # clean
cargo fmt --all --check                  # clean

npm run build -w sdk              # its prebuild regenerates sdk/src/program/ from idl/
npm run lint -w sdk               # clean
npm run test:unit -w sdk          # 143 passing
surfpool start --offline --no-deploy --ci &   # then, with target/deploy/token.so built:
npm run test:integration -w sdk   # 13 passing against the running surfpool; no reset between runs
```

## Build quirks that cost hours

- **SBPF v3**: devnet and testnet refuse to deploy v0, v1 and v2 programs
  (SIMD-0500) and `cargo build-sbf` defaults to v0, so build with
  `--arch v3` (Agave 4.x, platform-tools v1.58). Deploy with the 4.x CLI: 3.x
  refuses a v3 ELF, and 4.x sends over TPU unless given `--use-rpc`, which
  hangs against surfpool (the test harness passes it).
- **Alloy MSRV**: Cargo.lock pins the alloy tree to 1.6.3 (MSRV 1.88), from
  when the SBF toolchain shipped rustc 1.89. Platform-tools v1.58 ships rustc
  1.95, so the pin can be lifted.
- **Helios feature**: nori-bridge-head's helios 0.12.0 depends on alloy 2.x,
  which requires rustc 1.94.1. The root `Cargo.toml` takes
  `nori-sp1-helios-primitives` and `nori-hash` with `default-features = false`,
  leaving out their `helios` feature, so neither helios nor alloy 2.x enters
  the lock. Keep it that way without an SBF toolchain bump.
- **getrandom 0.2** (via rand_core ← k256/bls12_381) has no backend cfg for
  the sbpf target; `programs/token/Cargo.toml` forces its `custom` feature,
  which unifies across the graph. Nothing on-chain calls getrandom.
- **ring** (via ethereum_hashing ← tree_hash) compiles C with the platform
  clang and needs the freestanding headers passed via `CFLAGS` (above).
- The stack analyzer in `cargo build-sbf` prints "Error: Function …
  overflows the maximum allowed frame space" for dead third-party code
  (ring::rsa, crossbeam). Only frames in `token::*` matter.

## Invariants that bite if broken

- `lockedTokens` must stay at storage slot 2 of `NoriTokenBridge.sol`
  (`LOCKED_TOKENS_SLOT_INDEX`, and the "Should keep lockedTokens at slot 2"
  test). Reordering state vars above it invalidates every enqueued proof
  request and the SP1 circuit.
- The storage-slot indices in `test/NoriProofRequestQueue.ts` are mirrored in
  the SP1 guest (`nori-primitives` in nori-bridge-head). Changing them
  invalidates previously generated proofs.
- 1 bridge unit = 10¹² wei on the Ethereum side (`DECIMALS = 6`).
  `MAX_MAGNITUDE = 2⁶⁴−1` BU keeps the Solana-side `u64` mint conversion
  sound — do not raise `DECIMALS` or drop the cap.
- The bridge pins `proofQueue` as an immutable with no setter; the Solana
  side pins the same two addresses at `initialize`. Both sides move together
  or not at all.
- `NoriSolTokenBridge` is a **zero-copy** account (`AccountLoader`, 392
  bytes + 8-byte discriminator): the struct must stay `Pod` — fixed-size
  fields only, ordered so there is no padding, no Borsh/Vec.
- New `NoriSolTokenBridge` fields come out of `reserved`: shrink it by the
  field's size and keep the size assertion in `state.rs`. Never append past
  it; an account of another size does not load. `reserved` is zero, so a
  field carved from it must read zero as unset.
- Error codes are 6000 plus the variant's position in
  `NoriSolTokenBridgeError`: add variants only at the end (`error.rs`).
- `update`'s state account must stay `mut` — `load_mut()` rejects read-only
  accounts with `AccountNotMutable`. `mint`'s stays read-only so mints do
  not write-lock state against `update`.
- Proof queue batches are append-only PDAs at
  `[b"PROOF_QUEUE_BATCH", index.to_le_bytes()]`, created only by `update`
  and only for non-empty batches, with contiguous indices from 0
  (`proof_queue_batch_count`). Never overwrite or close them: `mint` trusts
  any program-owned `ProofRequestRootEntry` as a committed batch.
- Create program-owned PDAs only through `pda::create_program_owned_pda`:
  their addresses are predictable, and a bare `create_account` fails
  forever once someone pre-funds the address.
- Serialize into account data with `try_serialize(&mut &mut data[..])`,
  never `&mut *data` — the latter advances the account's stored slice, so
  later reads in the same instruction see empty data.

## Conventions

- Docs and comments must not reference the chain this SDK was forked from;
  describe the ETH→Solana design as it stands.
- Run `npm test` in `ethereum/` after any contract change; regenerate types
  via `npm run build` and commit the stabilized output.
- `.env.nori-eth-token-bridge` / `.env.nori-eth-timelock` are gitignored
  deploy outputs; the `.example` files are the committed templates.
- Keep README.md, DEPLOYMENT.md, and this file in sync with code changes.
- Changing and releasing the sdk (`@nori-zk/nori-bridge-solana-sdk`), in this order:
    1. Collect everything the apps need from it first, so one release covers it.
    2. Explain each change and why, and ask. Change nothing until the user says yes.
    3. Make the changes, bump the version (`package.json`, `sdk/package.json`, `package-lock.json`), and run its build, lint and unit tests.
    4. `git add` the changed paths and give the user the commit message. The user commits and pushes.
    5. Run `npm run publish -- --dry-run` (`nw-publish`) and report it. The user publishes.

## Lessons

jk89 was sad the agents ignored his abstraction and worked around it

- ystate and yaw are not in the training data. Without them, agents reach
  for what they know: promises, `async`/`await`, `firstValueFrom`, helper
  functions, one-shot reads, loading flags and `catchError` fallbacks. Before
  writing anything, read the ystate README, `rpc/connection/readThroughConnections.ts`
  with its `.impl.ts`, and one machine built on it
  (`proofQueue/bridgeState.ts` with its `.impl.ts`); then build the value as
  a machine the same way.
- The public API is the funnel: it exports machines, live streams, and the
  shared shapes an app builds its own machines from: a read
  (`readThroughConnectionsOf`, `startReadThroughConnectionsMachine`, whose
  read is given the clients), gated on another read machine
  (`readMachineValue$`, `readMachineChanged$`), with the lowest steps that
  read is built from (`ethRpcRead$`, `solanaRpcRead$`, `blockRanges`); a
  transaction (`sentTransactionOf`, `sentSolanaTransactionOf`); and the
  program's addresses as observables (`stateAddress$`, `mintCall$`). An
  app's own contracts and programs are its own machines, never the sdk's.
  Never export a runner (`forCalls$`,
  `forLogs$`, `forSolana$`), a one-shot read, a readiness gate or a
  transport's provider or RPC: every public piece a machine is built from
  becomes a way around the machine.
- Every value read through the connections is a machine: a two-line graph
  `define(readThroughConnectionsOf({ value }))` and a `createXMachine` that
  passes `startReadThroughConnectionsMachine` only what is its own: the
  read, the chains it needs and its refresh trigger (`bridgeState`,
  `solana/account`, `proofRequestWitness`). The factory holds everything
  every machine repeats. A value read once (a witness, a block's time) is
  still a machine whose refresh never comes. Pure functions stay functions.
- A read returns the graph's `current` data: `startReadThroughConnectionsMachine`
  checks it against the graph. A graph whose read can arrive at another
  node names its wider data type explicitly (`proofRequest.impl.ts`). A type
  that does not infer is fixed at its source, never annotated around.
- A `createXMachine` returns the running machine itself, with its controls
  on it (`retry()`, `loadMore()`): never a wrapper whose `.machine` the
  caller has to reach into. Its owner ends it with ystate's `stop()`.
- A read tries once. Retrying belongs to the machine (`failedWhile…`,
  `retryDue`, `retry()`); a retry loop inside a read hides the failure, keeps
  the machine in `loading` and tells the transport late.
- A transaction is a machine too, made for what it sends (an Ethereum call
  `{ to, data, value }`, or Solana instructions, its starting data) and sent
  only on a send request from outside (`send()`), gated on what sends it
  (`notReadyToSend` when it cannot). Ethereum's spread `sentTransactionOf`,
  Solana's `sentSolanaTransactionOf`, and each adds its sending node
  (`askingToSign` for a wallet, `sending` for a signer); the sent
  transaction is followed on the chain until it ends (`confirmed`,
  `reverted`, `replaced` or `dropped` on Ethereum; `confirmed`, `reverted`
  or `expired` past its `lastValidBlockHeight` on Solana). A transaction
  sent elsewhere is followed by its signature
  (`createSignatureStatusMachine`). Never wait for a receipt or a
  confirmation inside a promise; the machine owns it. A program call is one
  builder every path uses (`mintCall$`), never a send per signer.
- A machine's state holds what it shows in plain data: ystate widens every
  string type (`Widen`), brands included, so a value kit brands (an
  `Address`, a `Signature`, an `Instruction`) is held as its string or
  base64 form (`InstructionToSend`) and turned back with kit's checked
  constructors (`address()`, `signature()`) where it is sent, never cast.
- Tests read a machine as a stream that ends: `waitForNode`, `waitForState`,
  `nodesUntil`, `statesDuring`. Never subscribe into an array a test
  inspects later, never `sleep` and check, never a promise helper with
  `try/finally` around a machine. "Nothing happens" is asserted as the
  states it stays in (`statesDuring`).
- A subscription the sdk sends is confirmed against what a real local node
  answers, in an integration test on a running `surfpool start`
  (`sdk/src/tests/integration/`), never in a probe script. Surfpool refuses
  `rootSubscribe` and answers `slotSubscribe`, whose pushes carry the root,
  so new roots come from `slotSubscribe`. Two airdrops of the same amount
  within one blockhash are the same transaction with the same signature. An
  Ethereum event's topic comes from the contract that emits it
  (`PROOF_REQUESTED_TOPIC`, from the queue's own interface), never from an
  event added to a contract interface for the sdk's sake.
- Removing a public read removes a capability. Build its machine first,
  prove it with the tests, then take the read out of the public API, never
  the other way round.
- Machines are isolated by domain: each holds only its own domain's
  states. One machine uses another by gating its own transitions on the
  other's `state$`, as the ystate README shows: the heater's transitions
  gate on `temperature$` (the physics example, "Coupled systems"), and
  Payment's `pay` gates on `deps.auth.state$` (the auth example, README
  "Quick look" and the studio's checkout workspace). A graph can also
  spread another graph's nodes and edges into its own
  (`...readThroughConnectionsOf(...)`, as `transaction/signatureStatus.ts`
  adds `expired`). Never copy another machine's states into your own data.
- A machine describes one domain; everything else is the outside world,
  which it reaches only through `$`. Fixed configuration is not input: an
  address, a program id or an RPC URL known when the machine is made
  defines the machine. What arrives or changes during its life (data,
  another machine's state, the user, the chain) comes in through `$`, and
  the graph shows three things for it: the input arriving through `$`, an
  edge that fires only when the outside allows it (the gate), and the node
  the machine waits in until it does. That node is usually the one the
  gated edge leaves from: the heater waits in `idle` until
  `belowLowerLimit` lets it through, and Payment waits in `checkout` until
  `payRequest` brings the card. A node of its own is needed only when why
  it waits is something the domain shows or handles: Payment's
  `notLoggedIn`, which the user sees and `dismiss` leaves, or
  `waitingForConnectionWhile…`, which names the chain it waits on. A gate
  either waits or refuses: a filter in `$` waits silently (the heater's
  thresholds), an error edge refuses explicitly (`pay` errors into
  `notLoggedIn`); it refuses when the outside saying no is a state of the
  domain. Without these, the dependency is handled in code around the
  graph, and the graph no longer describes what the machine does.
- A machine has two environmental inputs (`start(entry, runningMachines,
  initialNodeData)` and each transition's `$`):
  - its initial state: what is static, known when the machine is made,
    flows in as the starting node's data (`initialNodeData`), so the
    machine's state shows it;
  - `$`: what may or may not have happened yet (an outcome still to come,
    another machine's state, the user, the chain).
  A signature status machine made for one signature reads until it reaches
  its commitment or expires; a receipt machine made for one transaction
  hash reads until it is mined. That input is its initial state, in the
  graph's data; never a value captured in a closure, where the machine's
  state does not show it.
- A transition's `$` is the external environment: "an Observable factory
  over the external environment", whose "emissions are outside the
  machine's control" (`clean/yaw/ystate/packages/ystate/README.md`, "Core
  concepts", the Σ row of "The formalism" and "Transitions";
  `TransitionShape.$` in `clean/yaw/ystate/packages/ystate/src/transitions.ts`).
  Everything outside the graph enters a machine only there: another
  system (Ethereum, Solana, Nori's server, the browser), another machine
  (`deps.auth.state$`), and the inputs of a call. So:
  - External state belongs in the streams that feed `$`; the graph holds
    only what the machine itself decides.
  - Input that arrives during a machine's life comes through an edge's
    `$`. Payment sits in `checkout` from the start; `pay` fires when
    `payRequest` emits, and `payRequest` carries the card
    (`clean/yaw/ystate/packages/example/src/payment.ts`, or the studio's
    checkout workspace in
    `clean/yaw/ystate/packages/studio/src/app-root/default-workspaces.ts`).
    Input the machine is made with is its initial state instead (see the
    two environmental inputs above).
  - Gating on another machine is also `$`: `pay` reads `deps.auth.state$`
    with `withLatestFrom`; when Auth is not `authenticated` its error edge
    goes to `notLoggedIn`, and `dismiss` brings it back to `checkout`. No
    helper and no spawned machine.
- The graph is the source of truth, and the data is left alone. Each edge's
  `$` takes its input exactly as its source gave it and decides, in its own
  line, with a guard named for what it checks: another machine's nodes as
  they are (`isNode`, `nodeHas` from `@yaw-rx/ystate/selectors`), the data
  itself (the bridge state's `finalized.slot > head.latestHead`), or an
  outside answer as it came back (`RequestResult`, `{ answered } |
  { failed }`, then `isDeclined`, `isRefused`). The guard narrows the type
  itself, so nothing is copied, relabelled or narrowed again, and the
  decision stays on the edge it belongs to. That is far stronger than the
  imperative code it replaced: a function beside the graph that ran a
  ternary or a `switch`, worked out which edge should fire, and returned the
  input rebuilt under a label (`{ outcome: 'caughtUp', ...head }`,
  `{ transition: 'sent', data }`), which a helper (`withOutcome`,
  `requestOutcomes` with its `taking...` functions, `sendingTransitions`)
  then matched back to the edge. That is a second, hand-written state
  machine beside ystate's: its strings repeat the graph's names and drift
  from them, it flattens machine output, and it hides the decision from the
  graph. On 2026-12-08 one pass deleted those helpers, 10 functions that
  relabelled their input (`sendOutcomeOf` twice, `sendResultOf`,
  `positionOf`, `arrivalOf` twice, `outcomeOf`, `sampleEventOf`,
  `chainCheck$`, `outcomeAfterRecheck$`), 14 label types (`RequestOutcome`,
  `SendResult` and `SolanaSendResult`, `SendOutcome` twice, `SwitchOutcome`,
  `ConnectingOutcome`, `ConnectOutcome`, `ShareOutcome`, `Arrival` twice,
  `ChainCheckOutcome`, `ChainClockSampleOutcome`, `SampleEvent`) and 2
  made-up nodes built in 5 places, and the graphs say more than before. Write
  each edge out explicitly, never through a generic go-between. `streamHas`
  (`utils/streams.ts`) is only for a stream that blends a non-graph result
  with graph output: the read-through's `read$`, where the read's own answer
  (`succeeded` or `failed`) meets the connection machines.
- `{ node, data }` is only ever a machine's own output, read off its
  `state$`. Never give a value no machine emitted a `node` field, never
  invent a node no graph has (a transport with no machine is
  `notConfigured: true`, not a node), and never flatten a machine's node into
  `{ name, ...data }`: in a loosely typed consumer the shape is what tells
  machine output from everything else, and flattened machine output turns
  into a "stream" that then needs labels and helpers. Read another machine's
  nodes as they are, as the front end does with a `switch` on `state.node`.
- A machine ends the way ystate ends it: its owner calls `stop()` on the
  running machine, `status$` says it stopped, and a stream handed out beside
  it ends with `untilStopped`. Never add a `closed` node, `closedWhile...`
  edges, a `close` transition fed by a `close$` subject, or a `close()` that
  pushes into it. That is a second lifecycle written beside ystate's, as the
  outcome labels were a second state machine, and it spreads: every reader
  then has to filter the made-up node out (`isLive`, `LiveChainClockState`,
  tests waiting for `'closed'`).
- Names come from definitions, never from what an agent finds handy. Use
  ystate's own words: a node is its name and its data together, so never
  call it a "state"; its data is the node's data; an edge fires on a
  transition, never a "move"; a machine enters and exits nodes, and "end",
  "ended" or "finished" are only for a terminal node. A stream is named for
  what each value it emits is, in the singular (`nodeName$`, not
  `nodeNames$`). A check used in a `filter` reads as a yes or no question
  (`isNode`, `nodeHas`, `streamHas`, `isDeclined`), never as a place
  (`atNode`). No coined jargon: `taking`, `moves`, `outcome` for something
  that is not a domain decision, `request` for something that is not a
  request, `ended` for a node that is not terminal. Distrust `...Of` names:
  nearly every relabelling function above was one (`sendOutcomeOf`,
  `arrivalOf`, `positionOf`, `outcomeOf`, `sampleEventOf`), and `stateOf$`
  named "the state of" something to avoid saying it gives the current node
  (`currentNode$`). An `...Of` name is usually a function turning one thing
  into another that a guard on the original would make unnecessary. A name
  that has to be explained is the wrong name; when the right word is
  unclear, ask, and propose names in a current-to-proposed table for the
  user to choose from.
- The graph holds the machine's own domain state; the outside world is
  observed in the shape it has, like `temperature$` in the heater example.
  Holding the outside world outside the graph is the idiom, not a break of
  it, when the state classifies an external system's behaviour. ystate's
  README shows both kinds of external system: the heater classifies the
  room by observing `temperature$` (the physics example), and Basket
  classifies auth by gating `checkout` on `deps.auth.state$` being
  `authenticated` (the auth example); neither holds the other's states in
  its graph. Read them before judging any state:
  - the heater and the room: `clean/yaw/ystate/packages/ystate/README.md`,
    section "Coupled systems" ("A heater FSM", then "A Physics
    simulation"); runnable in `clean/yaw/ystate/packages/example/src/heater.ts`.
  - Basket and auth: the same README, section "Quick look" (the Basket
    graph and its `checkout` transition), and "Machine sets with multiple
    machines" (Auth started by its owner and passed into
    `Basket.close().start('empty', { auth })`); runnable in
    `clean/yaw/ystate/packages/example/src/basket.ts`, `auth.ts` and
    `payment.ts`; the studio's checkout workspace in
    `clean/yaw/ystate/packages/studio/src/app-root/default-workspaces.ts`
    (search `checkout`).
  So in this sdk:
  - `sinceRead$` classifies the chain, as the heater classifies the room:
    whether it moved on since a read began.
  - the unprocessed machine's `scope.applied` classifies Nori's server, as
    Basket classifies auth: which update its pipeline has applied.
  - the wallet machine's `wallets` map classifies the browser: which
    wallets have announced themselves (EIP-6963).
  Keeping such an observation subscribed while the machine moves between
  nodes (`heldAcrossTransitions`) is part of observing it, not state. A `$`
  reading the entered node's data (`nodeDataOnEntry$`) reads the graph's own
  state, which is in the graph. Before calling something "state outside the
  graph", ask what it classifies: our domain belongs in the graph, an
  external system's behaviour does not.
- ystate's source is in `clean/yaw/ystate/packages/ystate/src`. Before
  writing any type or helper about a graph, look there first: a transition's
  name is `TransitionNames`, a transition `TransitionDef`, a node's data
  `ResolveNodeData`, a state `StateUnion`, a running machine
  `RunningMachine` / `RunningMachineSet`, a defined graph
  `IncidenceGraphSetMixin`, and the helpers on a machine's nodes are in
  `@yaw-rx/ystate/selectors` and `@yaw-rx/ystate/operators`. Writing your
  own copy of one is the same mistake as a hand-written union beside the
  graph.
- A shape several graphs share is written once and spread:
  `readThroughConnectionsOf(data)` (a value read and kept current),
  `connectionOf()` (every connection: http, the websockets and each
  wallet's), `wrongNetworkOf` (a connection whose check can find another
  network), `backgroundCheckedEdges` (a check every interval while ready:
  http and the wallets), `pacedOf` (`overwhelmed`: a connection whose
  requests go through grants), `walletOf(noWallet)` (each wallet, Ethereum's
  and Solana's: which wallets the browser offers and which one is in use),
  `WalletAccountShareGraph` (asking the wallet in use to share an account,
  both chains), `ChainChangesGraph` (Ethereum's and Solana's changes, both
  started by `startChainChangesMachine`). Their transitions are
  written once too (`readThroughConnectionsTransitions`,
  `connectionTransitions`, `wrongNetworkTransitions`,
  `backgroundCheckedTransitions`, `pacedTransitions`). One run per entry into
  a node, shared by the node's edges, is ystate's `runOnceOnEntry$`.
- A shared shape holds one concern, and a graph spreads only the shapes
  whose nodes it can reach. A node a machine can never enter is a dead end:
  Nori's websocket cannot be asked which network it serves, so its graph
  does not spread `wrongNetworkOf`; when one consumer needs only part of a
  shape, split the shape rather than carry the rest.
- A wallet is three machines, the same on both chains, each its own domain:
  the wallet (`walletOf`: which wallets the browser offers and which one is
  in use, with the account it shares as `walletInUse.account$`), asking it
  to share an account (`WalletAccountShareGraph`: the prompt the user
  answers in the wallet), and its connection (`connectionOf`: whether
  requests can run through it). The wallet machine owns the other two. The
  connection starts with its probe at the first wallet in use and connects
  again on each swap; the wallet's `stop()` stops the connection and the
  account share first, as they follow its states, then itself, as
  `transactionOf` stops its receipt. No machine copies another's data into
  its nodes: the connection reads the wallet in use from the wallet
  machine. What differs between the chains is only how each one builds its
  streams: Ethereum's account from `eth_accounts` and `accountsChanged`,
  Solana's from the Wallet Standard's `accounts` and `standard:events`. A
  wallet's chain is its connection's chain question, through `walletChain`:
  Ethereum asks `eth_chainId`, and Solana checks that the wallet lists the
  cluster's chain, whose genesis hash the config maps give. The chain's
  object hands out the wallet machine itself (`ethereum.wallet`,
  `solana.wallet`), with each control on the machine whose edge it fires:
  `chooseWallet` on the wallet, `shareAccount` on `accountShare`,
  `switchToExpectedChain` on the connection.
- Every request to an endpoint takes a turn from its connection's grants:
  reads, refreshes, retries, polls, subscriptions, sends and health checks.
  The only way to a transport's client is `clientOf(url, machine)` (or the
  runners and `ready$(machine)`, which call it), so a request without its
  machine does not compile. A transport fills the contract
  (`GrantedTransport`): its client over the granted send, and what "too
  many" looks like to its node, which differs per chain (`-32005` is a
  limit on Ethereum and an unhealthy node on Solana).
- Behaviour against an endpoint is tested against the real clients
  (`@solana/kit`, ethers) in front of a local endpoint that misbehaves as a
  real one does (`rateLimitedEndpoint.unit.spec.ts`, the socket server in
  `websocketConnection.unit.spec.ts`), and against surfpool where a real
  node's answer is the question. A fake shaped by an assumption proves only
  the assumption.
- `refreshOn` is followed from before each read: its first emission says it
  is following, each later one that a refresh is due. A chain trigger is
  `changesOf$` of an owned chain changes machine, following once it knows
  where it starts (its first poll, or the node acknowledging the
  subscription); anything without a starting point goes through `dueOn`.
  On Solana the trigger is the narrowest watch that names the change
  (`{ account }` for an account's value, `{ mentions }` for transactions,
  `{ signature, commitment }` for one transaction), never every root or
  every program call. Starting a trigger only once the value is held
  misses what changes during the read.
- A read from a chain is an observable named for what it gives
  (`bridgeState$`, `proofQueueBatches$`), built on one lowest step:
  `ethRpcRead$` (the one ethers call, its failure an
  `EthRpcTransportError`) or `solanaRpcRead$` (the one `@solana/kit` call,
  abortable, its transport failure a `SolanaRpcTransportError`); loops over
  block ranges are `from(blockRanges(…)).pipe(concatMap(…))`. A read that
  returns what a later read needs (a batch's account address) returns it,
  never derives it again. A read that awaits another read is logic in
  promises.
- Stop using promises: this is an rxjs library. Every function, lambda,
  runner and API the sdk exposes takes and returns observables or machines.
  A promise exists only inside the lowest step, where a dependency (ethers,
  `@solana/kit`) returns one, wrapped once with `defer`; nothing above it
  sees a promise.

- The connection layer (`createConnections`, each transport's machine,
  `readThroughConnections$`, the readiness streams) and the machines exist
  so that nothing else handles connectivity. Use them; never work around
  them. Before writing code, find how the abstraction already does it.
- Machines are for abstraction. Every read through the connections is one
  machine driven by a lambda (the read, the chains it needs, when to read
  again); domain state lives in the value the lambda returns. Code is never
  copied: the second time the same code appears, it is abstracted into one
  place every user calls (`utils/arrays.ts`'s `chunk` and `range`). That
  covers a machine's waiting, failed and retry edges, and the setup every
  `createXMachine` repeats (its subjects, `currentNode$`, `implement`, `start`
  and `retry()`).
- Nothing is read once. A value that can change is kept current on its
  trigger (new heads, logs, an account changing, a recheck signal). A
  one-shot read (`fetch…`, `…From`, a promise) is only ever the step a
  machine runs; no stream swallows a failure with `catchError(() => EMPTY)`:
  a failure is a state.
- Finding a shortcut means searching the whole codebase for the same
  pattern and fixing every instance.

## How a machine's API is built

A factory (`createXMachine`, or a transport's own) builds a machine and returns the running machine itself, extended with `Object.assign`: its controls, the streams it hands out, and the machines it owns. A control is a `Subject` that feeds the `$` of the edge it fires. The caller pushes into it, either directly or through a method that does it for them (`chooseWallet(uuid)` pushes into `chooseWallet$`), so a caller asks and the graph decides whether anything happens. Each control sits on the machine whose edge it fires. A machine that starts other machines owns them. It keeps ystate's own `stop` and replaces it on the machine with one that stops what it owns, and anything it owns that follows its states stops before it does. A machine started later, when the owner reaches some node, is handed out through a `ReplaySubject` and stopped through that same subject. A machine's own running instance goes through a `ReplaySubject` too (`started$`), because its `$` is written before it starts. Things that live and die together are made together: a connection's probe is created and started beside its connection. Before building a machine, find these patterns in the existing factories (`transactionOf`, the deposit, the HTTP connection) and follow them.

## Types

1. **Code that is generic over a graph inherits the graph's generics.** A shared spread that reads its host's states is generic over the host's node map, constrained by the spread's own nodes. Its `state$` is `Observable<StateUnion<TNodes>>`, and the host's map is inferred from the caller. A fixed type in its place (`GraphState`, `RunningNode`, `object`) erases what the caller passed. Every read after that comes out `never` or `unknown`, and casts follow.

2. **A generics problem is solved with generics.** Changing the API so the generic code no longer has to be written is not a fix. Taking a node's data instead of `state$`, a cast, an `is`, an `&` or a placeholder only moves the problem. The fix is the missing type parameter, threaded through.

3. **A cast hides bugs.** `as`, `as unknown as` and a hand-written `x is T` tell the compiler to stop checking, so it can't find what is wrong. A fake typed with the real state shows how far the fake is from the real thing.

4. **A type error is traced to where the type was lost before anything is blamed.** An error in a library's type is first assumed to be in the caller's code. A library change needs proof that the bug is the library's, shown against every consumer of it. Its strictness doesn't give way to make the caller compile.

5. **A type problem is solved by iterating in scratch until it works.** It is never solved by changing the API, a cast or a predicate to get past it. Each attempt is shown to compile and to refuse what it should refuse, using the real types or exact copies of them.

6. **A value takes the existing type highest in its hierarchy that gives everything it uses.** It is never a type assembled with `Pick`, `&` or an inline shape, and never a new copy of one that exists. When no existing type fits, that is raised as a question.

7. **A change is explained before it is made: what it is and why, unhedged.** The work waits for a yes.

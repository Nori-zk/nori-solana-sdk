//! Operator CLI for a deployed Nori Solana token bridge program.
//!
//! Wraps [`proof_submitter::SolanaProofSubmitter`]; run from the repo root
//! with `cargo run -p nori-cli -- <command> --help`.

use alloy_primitives::{hex, Address, B256};
use anchor_lang::prelude::Pubkey;
use anyhow::{bail, ensure, Context, Result};
use clap::{Args, Parser, Subcommand};
use proof_submitter::{
    fetch_bridge_state, fetch_upgrade_authority, load_update_proof, read_keypair_file,
    AuthorityCall, SolanaProofSubmitter, SubmitterError,
};
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use std::{
    io::{BufRead, Write},
    path::PathBuf,
};
use token::state::{NoriSolTokenBridge, NoriSolTokenBridgeInit};

const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;

#[derive(Parser)]
#[command(
    name = "nori-cli",
    about = "Operator commands for the Nori Solana token bridge"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Send the one-off `initialize` to an already deployed token program:
    /// creates the bridge state PDA and the token mint and pins the init
    /// values (DEPLOYMENT.md §6). It cannot be repeated for a program id.
    /// Only the program's upgrade authority can send it.
    Initialize(InitializeArgs),
    /// Print the bridge's vkey and authority, with anything pending.
    ShowState(ShowStateArgs),
    /// Authority: propose a new vkey for `update`; with `--execute`, switch
    /// to it in the same transaction (allowed while the delay is zero).
    ProposeVk(ProposeVkArgs),
    /// Authority: switch `update` to the pending vkey.
    ExecuteVk(AuthorityArgs),
    /// Authority: drop the pending vkey.
    CancelVk(AuthorityArgs),
    /// Authority: name the key that may take over the authority.
    TransferAuthority(TransferAuthorityArgs),
    /// Pending authority: take over the authority.
    AcceptAuthority(AuthorityArgs),
}

/// RPC endpoint, payer and program. Each flag falls back to the env var the
/// proof submitter reads (`.env` in the working directory is loaded too).
#[derive(Args)]
struct Connection {
    /// Solana JSON-RPC endpoint.
    // hide_env_values: --help would otherwise print the URL's API key.
    #[arg(
        short = 'u',
        long = "url",
        env = "SOLANA_RPC_NETWORK_URL",
        hide_env_values = true
    )]
    rpc_url: String,

    /// Signer keypair file (Solana CLI `id.json` format); pays the fees.
    /// For `initialize`, the program's upgrade authority, which becomes the
    /// bridge's `authority`.
    #[arg(short = 'k', long, env = "SOLANA_PAYER_KEYPAIR_PATH")]
    keypair: PathBuf,

    /// Deployed token program id.
    #[arg(long, env = "NORI_SOL_TOKEN_PROGRAM_ID", default_value_t = token::id())]
    program_id: Pubkey,
}

/// `NoriSolTokenBridgeInit` fields. With `--proof`, the store hash, proof
/// queue address, latest head and queue cursor come from that proof's input
/// side (making it the first valid `update`); otherwise pass all six.
#[derive(Args)]
struct InitializeArgs {
    #[command(flatten)]
    connection: Connection,

    /// First `update` proof JSON (nori-bridge-head output).
    #[arg(long, value_name = "PATH")]
    proof: Option<PathBuf>,

    /// Execution state root at the start point (§4 `initialVerifiedStateRoot`).
    #[arg(long, value_name = "HEX32")]
    verified_state_root: B256,

    /// `NoriTokenBridge` address on Ethereum (§3 `EthBridge`).
    #[arg(long, value_name = "HEX20")]
    eth_token_bridge_address: Address,

    /// Helios store input hash at the start point (§4 `initialStoreHash`).
    #[arg(
        long,
        value_name = "HEX32",
        required_unless_present = "proof",
        conflicts_with = "proof"
    )]
    latest_helios_store_input_hash: Option<B256>,

    /// `NoriProofRequestQueue` address on Ethereum (§3 `EthQueue`).
    #[arg(
        long,
        value_name = "HEX20",
        required_unless_present = "proof",
        conflicts_with = "proof"
    )]
    eth_proof_queue_address: Option<Address>,

    /// Beacon slot at the start point; the first `update` must resume from it.
    #[arg(
        long,
        value_name = "SLOT",
        required_unless_present = "proof",
        conflicts_with = "proof"
    )]
    latest_head: Option<u64>,

    /// Proof request queue cursor at the start point (§4 `initialQueueCursor`).
    #[arg(
        long,
        value_name = "CURSOR",
        required_unless_present = "proof",
        conflicts_with = "proof"
    )]
    queue_cursor: Option<u64>,

    /// Run the checks and print the summary without sending.
    #[arg(long)]
    dry_run: bool,

    /// Send without the confirmation prompt.
    #[arg(short = 'y', long)]
    yes: bool,
}

/// The bridge to read.
#[derive(Args)]
struct ShowStateArgs {
    /// Solana JSON-RPC endpoint.
    #[arg(
        short = 'u',
        long = "url",
        env = "SOLANA_RPC_NETWORK_URL",
        hide_env_values = true
    )]
    rpc_url: String,

    /// Deployed token program id.
    #[arg(long, env = "NORI_SOL_TOKEN_PROGRAM_ID", default_value_t = token::id())]
    program_id: Pubkey,
}

/// Connection plus the send controls every authority command shares.
#[derive(Args)]
struct AuthorityArgs {
    #[command(flatten)]
    connection: Connection,

    /// Run the checks and print the summary without sending.
    #[arg(long)]
    dry_run: bool,

    /// Send without the confirmation prompt.
    #[arg(short = 'y', long)]
    yes: bool,
}

#[derive(Args)]
struct ProposeVkArgs {
    #[command(flatten)]
    authority: AuthorityArgs,

    /// The new vkey (SP1 program vkey hash).
    #[arg(long, value_name = "HEX32", required_unless_present = "proof")]
    vk: Option<B256>,

    /// Take the new vkey from this proof JSON instead.
    #[arg(long, value_name = "PATH", conflicts_with = "vk")]
    proof: Option<PathBuf>,

    /// Also execute it in the same transaction.
    #[arg(long)]
    execute: bool,
}

impl ProposeVkArgs {
    fn new_vk(&self) -> Result<B256> {
        match (&self.vk, &self.proof) {
            (Some(vk), _) => Ok(*vk),
            (None, Some(path)) => Ok(load_update_proof(path)
                .with_context(|| format!("loading {}", path.display()))?
                .program_vkey
                .into()),
            (None, None) => bail!("--vk or --proof is required"),
        }
    }
}

#[derive(Args)]
struct TransferAuthorityArgs {
    #[command(flatten)]
    authority: AuthorityArgs,

    /// The key that may accept the authority.
    #[arg(long, value_name = "PUBKEY")]
    new_authority: Pubkey,
}

impl InitializeArgs {
    fn init_values(&self) -> Result<NoriSolTokenBridgeInit> {
        let Some(path) = &self.proof else {
            // clap enforces these when --proof is absent.
            return Ok(NoriSolTokenBridgeInit {
                verified_state_root: self.verified_state_root.into(),
                latest_helios_store_input_hash: self
                    .latest_helios_store_input_hash
                    .context("--latest-helios-store-input-hash is required")?
                    .into(),
                eth_proof_queue_address: self
                    .eth_proof_queue_address
                    .context("--eth-proof-queue-address is required")?
                    .into(),
                eth_token_bridge_address: self.eth_token_bridge_address.into(),
                latest_head: self.latest_head.context("--latest-head is required")?,
                queue_cursor: self.queue_cursor.context("--queue-cursor is required")?,
            });
        };
        let proof =
            load_update_proof(path).with_context(|| format!("loading {}", path.display()))?;
        // initialize pins nori-elf's vkey; a proof for any other vkey could
        // never be accepted as an update.
        ensure!(
            proof.program_vkey == nori_elf::NORI_SP1_HELIOS_PROGRAM_VK,
            "{} was proven for program vkey 0x{}, but initialize pins 0x{} (nori-elf)",
            path.display(),
            hex::encode(proof.program_vkey),
            hex::encode(nori_elf::NORI_SP1_HELIOS_PROGRAM_VK),
        );
        Ok(proof.bridge_init(self.verified_state_root, self.eth_token_bridge_address)?)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    match Cli::parse().command {
        Command::Initialize(args) => initialize(args).await,
        Command::ShowState(args) => show_state(args).await,
        Command::ProposeVk(args) => {
            let new_vk = args.new_vk()?;
            let mut calls = vec![AuthorityCall::ProposeVkUpdate { new_vk: new_vk.0 }];
            if args.execute {
                calls.push(AuthorityCall::ExecuteVkUpdate);
            }
            send_authority(args.authority, &calls, &format!("new vkey {new_vk}")).await
        }
        Command::ExecuteVk(args) => {
            send_authority(
                args,
                &[AuthorityCall::ExecuteVkUpdate],
                "execute pending vkey",
            )
            .await
        }
        Command::CancelVk(args) => {
            send_authority(
                args,
                &[AuthorityCall::CancelVkUpdate],
                "cancel pending vkey",
            )
            .await
        }
        Command::TransferAuthority(args) => {
            let new_authority = args.new_authority;
            send_authority(
                args.authority,
                &[AuthorityCall::TransferAuthority { new_authority }],
                &format!("hand authority to {new_authority} (it must accept)"),
            )
            .await
        }
        Command::AcceptAuthority(args) => {
            send_authority(args, &[AuthorityCall::AcceptAuthority], "accept authority").await
        }
    }
}

async fn show_state(args: ShowStateArgs) -> Result<()> {
    let client = RpcClient::new(args.rpc_url.clone());
    let endpoint = redact_query(&args.rpc_url);
    let state = fetch_bridge_state(&client, &args.program_id)
        .await
        .with_context(|| format!("reading the bridge state from {endpoint}"))?;
    let upgrade_authority = fetch_upgrade_authority(&client, &args.program_id).await;
    println!(
        "{}",
        describe_state(&state, &upgrade_authority_text(upgrade_authority))
    );
    Ok(())
}

/// The upgrade authority as `show-state` prints it. Only printed, so a
/// failed read is shown rather than stopping the command.
fn upgrade_authority_text(read: Result<Option<Pubkey>, SubmitterError>) -> String {
    match read {
        Ok(Some(key)) => key.to_string(),
        Ok(None) => "none (final)".into(),
        Err(error) => format!("unknown ({error})"),
    }
}

/// The vkey and authority part of the bridge state, for the operator.
fn describe_state(state: &NoriSolTokenBridge, upgrade_authority: &str) -> String {
    let mut lines = vec![
        format!("nori_bridge_vk      {}", B256::from(state.nori_bridge_vk)),
        format!("authority           {}", state.authority),
        format!("upgrade authority   {upgrade_authority}"),
        format!("latest_head         {}", state.latest_head),
        format!("queue_cursor        {}", state.queue_cursor),
    ];
    if state.pending_nori_bridge_vk != [0; 32] {
        lines.push(format!(
            "pending vkey        {} (executable from unix time {})",
            B256::from(state.pending_nori_bridge_vk),
            state.pending_vk_activation_ts
        ));
    }
    if state.pending_authority != Pubkey::default() {
        lines.push(format!("pending authority   {}", state.pending_authority));
    }
    lines.join("\n")
}

/// Print the current state and `what`, confirm, then send `calls` signed by
/// the keypair.
async fn send_authority(args: AuthorityArgs, calls: &[AuthorityCall], what: &str) -> Result<()> {
    let AuthorityArgs {
        connection,
        dry_run,
        yes,
    } = args;
    let submitter = connection.submitter()?;
    let endpoint = redact_query(submitter.rpc_url()).to_string();
    let state = submitter
        .fetch_state()
        .await
        .with_context(|| format!("reading the bridge state from {endpoint}"))?;
    let upgrade_authority = upgrade_authority_text(submitter.fetch_upgrade_authority().await);

    println!(
        "Nori bridge on {endpoint}, program {}",
        submitter.program_id()
    );
    println!("{}", describe_state(&state, &upgrade_authority));
    let signer = submitter.payer_pubkey();
    println!("signer              {signer}");
    println!("action              {what}");
    // The program refuses these too; checking first gives a readable error.
    let (role, allowed) = if calls == [AuthorityCall::AcceptAuthority] {
        ("pending authority", state.pending_authority)
    } else {
        ("authority", state.authority)
    };
    ensure!(signer == allowed, "{signer} is not the bridge's {role}");
    let proposes_vk = calls
        .iter()
        .any(|call| matches!(call, AuthorityCall::ProposeVkUpdate { .. }));
    ensure!(
        !proposes_vk || state.pending_nori_bridge_vk == [0; 32],
        "vkey {} is already pending; cancel-vk first",
        B256::from(state.pending_nori_bridge_vk)
    );

    if dry_run {
        println!("dry run: not sent");
        return Ok(());
    }
    if !yes && !confirm("Send?")? {
        bail!("aborted");
    }
    let result = submitter
        .submit_authority(calls)
        .await
        .context("transaction failed")?;
    println!("tx {}", result.tx_hash);
    Ok(())
}

impl Connection {
    fn submitter(&self) -> Result<SolanaProofSubmitter> {
        let payer = read_keypair_file(&self.keypair.to_string_lossy())?;
        Ok(SolanaProofSubmitter::new(
            self.rpc_url.clone(),
            payer,
            self.program_id,
        ))
    }
}

async fn initialize(args: InitializeArgs) -> Result<()> {
    let init_values = args.init_values()?;
    let submitter = args.connection.submitter()?;
    let program_id = submitter.program_id();
    let client = RpcClient::new(submitter.rpc_url().to_string());
    let (state, mint, payer) = (
        submitter.state_address(),
        submitter.mint_address(),
        submitter.payer_pubkey(),
    );
    let endpoint = redact_query(submitter.rpc_url());

    let accounts = client
        .get_multiple_accounts(&[program_id, state])
        .await
        .with_context(|| format!("reading accounts from {endpoint}"))?;
    match &accounts[0] {
        None => bail!("no account at program id {program_id} on {endpoint}; deploy first"),
        Some(account) if !account.executable => {
            bail!("{program_id} on {endpoint} is not an executable program")
        }
        Some(_) => {}
    }
    if accounts[1].is_some() {
        bail!("already initialized: bridge state {state} exists on {endpoint}");
    }
    let upgrade_authority = fetch_upgrade_authority(&client, &program_id)
        .await
        .with_context(|| format!("reading the program's upgrade authority from {endpoint}"))?;
    ensure!(
        upgrade_authority == Some(payer),
        "{payer} is not the program's upgrade authority ({}); only it can initialize",
        upgrade_authority.map_or("none, deployed as final".into(), |key| key.to_string()),
    );
    let balance = client.get_balance(&payer).await?;

    println!("Nori bridge initialize");
    println!("  rpc                             {endpoint}");
    println!("  program                         {program_id}");
    println!(
        "  payer / upgrade authority       {payer} ({} SOL)",
        balance as f64 / LAMPORTS_PER_SOL
    );
    println!("  state PDA                       {state}");
    println!("  mint PDA                        {mint}");
    println!("init values");
    println!(
        "  verified_state_root             {}",
        B256::from(init_values.verified_state_root)
    );
    println!(
        "  latest_helios_store_input_hash  {}",
        B256::from(init_values.latest_helios_store_input_hash)
    );
    println!(
        "  eth_proof_queue_address         {}",
        Address::from(init_values.eth_proof_queue_address)
    );
    println!(
        "  eth_token_bridge_address        {}",
        Address::from(init_values.eth_token_bridge_address)
    );
    println!(
        "  latest_head                     {}",
        init_values.latest_head
    );
    println!(
        "  queue_cursor                    {}",
        init_values.queue_cursor
    );
    println!(
        "  nori_bridge_vk (nori-elf)       0x{}",
        hex::encode(nori_elf::NORI_SP1_HELIOS_PROGRAM_VK)
    );
    if program_id != token::id() {
        println!(
            "warning: {program_id} differs from the declared id {}; the program rejects \
             calls unless its binary was built with a matching declare_id",
            token::id()
        );
    }

    if args.dry_run {
        println!("dry run: not sent");
        return Ok(());
    }
    if !args.yes && !confirm("Send initialize? It cannot be repeated for this program id.")? {
        bail!("aborted");
    }

    let result = submitter
        .submit_initialize(init_values)
        .await
        .context("initialize failed")?;
    println!("initialize tx {}", result.tx_hash);
    if let Some(cu) = result.cu_consumed {
        println!("compute units {cu}");
    }
    Ok(())
}

/// Endpoint without its query string, which often carries an API key.
fn redact_query(url: &str) -> &str {
    url.split_once('?').map_or(url, |(base, _)| base)
}

fn confirm(question: &str) -> Result<bool> {
    print!("{question} [y/N] ");
    std::io::stdout().flush()?;
    let mut answer = String::new();
    std::io::stdin().lock().read_line(&mut answer)?;
    Ok(matches!(answer.trim(), "y" | "Y" | "yes"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{error::ErrorKind, CommandFactory};

    const FIRST_PROOF: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../proof-submitter/example-proofs/11751008-v6.1.0.json"
    );
    const STATE_ROOT: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
    const BRIDGE: &str = "0x2222222222222222222222222222222222222222";
    const CONNECTION: [&str; 4] = ["--url", "http://127.0.0.1:8899", "--keypair", "id.json"];

    fn parse(extra: &[&str]) -> Result<InitializeArgs, clap::Error> {
        let mut argv = vec!["nori-cli", "initialize"];
        argv.extend(CONNECTION);
        argv.extend([
            "--verified-state-root",
            STATE_ROOT,
            "--eth-token-bridge-address",
            BRIDGE,
        ]);
        argv.extend(extra);
        Cli::try_parse_from(argv).map(|cli| match cli.command {
            Command::Initialize(args) => args,
            _ => unreachable!("parsed initialize"),
        })
    }

    fn parse_propose_vk(extra: &[&str]) -> Result<ProposeVkArgs, clap::Error> {
        let mut argv = vec!["nori-cli", "propose-vk"];
        argv.extend(CONNECTION);
        argv.extend(extra);
        Cli::try_parse_from(argv).map(|cli| match cli.command {
            Command::ProposeVk(args) => args,
            _ => unreachable!("parsed propose-vk"),
        })
    }

    #[test]
    fn propose_vk_takes_a_vkey_or_a_proofs_vkey() {
        let vk = "0x00e51197676aceacae2d0b4810c9f421b5b47a86b55031dcbe034ef4cee2a6a7";
        let args = parse_propose_vk(&["--vk", vk, "--execute"]).unwrap();
        assert_eq!(args.new_vk().unwrap(), vk.parse::<B256>().unwrap());
        assert!(args.execute);

        let args = parse_propose_vk(&["--proof", FIRST_PROOF]).unwrap();
        assert_eq!(
            args.new_vk().unwrap(),
            B256::from(load_update_proof(FIRST_PROOF).unwrap().program_vkey)
        );
        assert!(!args.execute);

        let err = parse_propose_vk(&[]).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
        let err = parse_propose_vk(&["--vk", vk, "--proof", FIRST_PROOF])
            .err()
            .unwrap();
        assert_eq!(err.kind(), ErrorKind::ArgumentConflict);
    }

    #[test]
    fn describe_state_shows_pending_changes_only_when_set() {
        use bytemuck::Zeroable;
        let mut state = NoriSolTokenBridge::zeroed();
        state.authority = Pubkey::new_from_array([1; 32]);
        let quiet = describe_state(&state, &upgrade_authority_text(Ok(None)));
        assert!(quiet.contains("upgrade authority   none (final)"));
        assert!(!quiet.contains("pending"));

        state.pending_nori_bridge_vk = [2; 32];
        state.pending_vk_activation_ts = 1_800_000_000;
        state.pending_authority = Pubkey::new_from_array([3; 32]);
        let pending = describe_state(&state, &upgrade_authority_text(Ok(Some(state.authority))));
        assert!(pending.contains(&format!("pending vkey        {}", B256::from([2u8; 32]))));
        assert!(pending.contains("executable from unix time 1800000000"));
        assert!(pending.contains(&format!(
            "pending authority   {}",
            Pubkey::new_from_array([3; 32])
        )));
    }

    #[test]
    fn clap_definition_is_valid() {
        Cli::command().debug_assert();
    }

    #[test]
    fn explicit_init_values() {
        let args = parse(&[
            "--latest-helios-store-input-hash",
            "0x3333333333333333333333333333333333333333333333333333333333333333",
            "--eth-proof-queue-address",
            "0x4444444444444444444444444444444444444444",
            "--latest-head",
            "11298112",
            "--queue-cursor",
            "7",
        ])
        .unwrap();
        assert_eq!(args.connection.program_id, token::id());
        let init = args.init_values().unwrap();
        assert_eq!(init.verified_state_root.0, [0x11; 32]);
        assert_eq!(init.latest_helios_store_input_hash.0, [0x33; 32]);
        assert_eq!(init.eth_proof_queue_address.0, [0x44; 20]);
        assert_eq!(init.eth_token_bridge_address.0, [0x22; 20]);
        assert_eq!(init.latest_head, 11_298_112);
        assert_eq!(init.queue_cursor, 7);
    }

    #[test]
    fn init_values_from_proof() {
        let init = parse(&["--proof", FIRST_PROOF])
            .unwrap()
            .init_values()
            .unwrap();
        let expected = load_update_proof(FIRST_PROOF)
            .unwrap()
            .bridge_init(STATE_ROOT.parse().unwrap(), BRIDGE.parse().unwrap())
            .unwrap();
        assert_eq!(init.verified_state_root, expected.verified_state_root);
        assert_eq!(
            init.latest_helios_store_input_hash,
            expected.latest_helios_store_input_hash
        );
        assert_eq!(
            init.eth_proof_queue_address,
            expected.eth_proof_queue_address
        );
        assert_eq!(init.eth_token_bridge_address.0, [0x22; 20]);
        assert_eq!(init.latest_head, expected.latest_head);
        assert_eq!(init.queue_cursor, expected.queue_cursor);
    }

    #[test]
    fn proof_conflicts_with_proof_derived_values() {
        let err = parse(&["--proof", FIRST_PROOF, "--latest-head", "1"])
            .err()
            .unwrap();
        assert_eq!(err.kind(), ErrorKind::ArgumentConflict);
    }

    #[test]
    fn explicit_values_are_all_required_without_proof() {
        let err = parse(&["--latest-head", "1"]).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument);
    }

    #[test]
    fn redacts_query_string() {
        assert_eq!(
            redact_query("https://rpc.example/?api-key=secret"),
            "https://rpc.example/"
        );
        assert_eq!(
            redact_query("http://127.0.0.1:8899"),
            "http://127.0.0.1:8899"
        );
    }
}

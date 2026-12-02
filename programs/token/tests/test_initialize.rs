//! `initialize` on a local surfpool validator: only the program's upgrade
//! authority can initialize, and it becomes the stored `authority`; the SPL
//! mint and the bridge state are written as configured.

use {
    alloy_primitives::{Address, B256},
    anchor_lang::{
        prelude::Pubkey,
        solana_program::{
            bpf_loader_upgradeable::get_program_data_address, instruction::Instruction,
            system_program,
        },
        AccountDeserialize, InstructionData, ToAccountMetas,
    },
    anchor_spl::token_interface::Mint,
    solana_keypair::Keypair,
    solana_rpc_client::nonblocking::rpc_client::RpcClient,
    solana_signer::Signer,
    test_utils::{
        deploy_program_at, deploy_program_with_cli, error_code, funded_keypair, send, Surfpool,
    },
    token::state::{NoriSolTokenBridge, NoriSolTokenBridgeInit},
};

const PROGRAM_SO: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../target/deploy/token.so");

// 6000 + NoriSolTokenBridgeError variant index; 2006 is Anchor's ConstraintSeeds.
const ERR_NOT_UPGRADE_AUTHORITY: u32 = 6017;
const ERR_CONSTRAINT_SEEDS: u32 = 2006;

fn init_values() -> NoriSolTokenBridgeInit {
    NoriSolTokenBridgeInit {
        verified_state_root: B256::from([1u8; 32]).into(),
        latest_helios_store_input_hash: B256::from([3u8; 32]).into(),
        eth_proof_queue_address: Address::from([4u8; 20]).into(),
        eth_token_bridge_address: Address::from([5u8; 20]).into(),
        latest_head: 42,
        queue_cursor: 7,
    }
}

fn pda(seed: &[u8]) -> Pubkey {
    Pubkey::find_program_address(&[seed], &token::id()).0
}

fn state() -> Pubkey {
    pda(token::constants::NORI_SOL_TOKEN_BRIDGE_STATE_SEED)
}

fn token_mint() -> Pubkey {
    pda(token::constants::NORI_SOL_TOKEN_BRIDGE_SEED)
}

/// `initialize` paid by `payer`, checked against `program_data`.
fn initialize_ix(payer: &Pubkey, program_data: Pubkey) -> Instruction {
    Instruction::new_with_bytes(
        token::id(),
        &token::instruction::Initialize {
            init_values: init_values(),
        }
        .data(),
        token::accounts::Initialize {
            payer: *payer,
            token: token_mint(),
            state: state(),
            program_data,
            system_program: system_program::ID,
            token_program: anchor_spl::token::ID,
        }
        .to_account_metas(None),
    )
}

/// Surfpool with the program deployed; `deployer` is its upgrade authority.
async fn deployed() -> (Surfpool, RpcClient, Keypair) {
    let surfpool = Surfpool::start().await;
    let client = surfpool.client();
    let deployer = funded_keypair(&client, 5_000_000_000).await;
    deploy_program_with_cli(&surfpool, &deployer, PROGRAM_SO);
    (surfpool, client, deployer)
}

#[tokio::test]
async fn upgrade_authority_initializes() {
    let (_surfpool, client, deployer) = deployed().await;

    send(
        &client,
        &deployer,
        initialize_ix(&deployer.pubkey(), get_program_data_address(&token::id())),
        &[],
    )
    .await
    .expect("initialize must succeed");

    let token_account = client.get_account(&token_mint()).await.unwrap();
    let token_state = Mint::try_deserialize(&mut &token_account.data[..]).unwrap();
    assert_eq!(token_state.decimals, token::constants::TOKEN_DECIMALS);
    assert_eq!(token_state.supply, 0);
    let state_authority = anchor_lang::solana_program::program_option::COption::Some(state());
    assert_eq!(token_state.mint_authority, state_authority);
    assert_eq!(token_state.freeze_authority, state_authority);

    let state_account = client.get_account(&state()).await.unwrap();
    let state_state = *bytemuck::from_bytes::<NoriSolTokenBridge>(
        &state_account.data[8..8 + std::mem::size_of::<NoriSolTokenBridge>()],
    );
    let init = init_values();
    assert_eq!(state_state.authority, deployer.pubkey());
    assert_eq!(state_state.latest_head, 42);
    assert_eq!(state_state.queue_cursor, 7);
    assert_eq!(state_state.proof_queue_batch_count, 0);
    assert_eq!(
        state_state.verified_state_root,
        <[u8; 32]>::from(init.verified_state_root)
    );
    assert_eq!(
        state_state.nori_bridge_vk,
        nori_elf::NORI_SP1_HELIOS_PROGRAM_VK
    );
    assert_eq!(
        state_state.latest_helios_store_input_hash,
        <[u8; 32]>::from(init.latest_helios_store_input_hash)
    );
    assert_eq!(
        state_state.eth_proof_queue_address,
        <[u8; 20]>::from(init.eth_proof_queue_address)
    );
    assert_eq!(
        state_state.eth_token_bridge_address,
        <[u8; 20]>::from(init.eth_token_bridge_address)
    );
    assert_eq!(state_state.pending_nori_bridge_vk, [0; 32]);
    assert_eq!(state_state.pending_vk_activation_ts, 0);
    assert_eq!(state_state.pending_authority, Pubkey::default());
    assert_eq!(state_state.reserved, [0; 128]);
    assert_eq!(state_account.data.len(), 8 + 392);
}

#[tokio::test]
async fn other_signer_cannot_initialize() {
    let (_surfpool, client, _deployer) = deployed().await;
    let outsider = funded_keypair(&client, 1_000_000_000).await;

    let code = error_code(
        &client,
        &outsider,
        initialize_ix(&outsider.pubkey(), get_program_data_address(&token::id())),
        &[],
    )
    .await;
    assert_eq!(code, ERR_NOT_UPGRADE_AUTHORITY);
    assert!(client.get_account(&state()).await.is_err());
}

/// An outsider who deploys their own copy of the program is the upgrade
/// authority of that copy; its ProgramData must not pass for this program's.
#[tokio::test]
async fn another_programs_program_data_is_refused() {
    let (surfpool, client, _deployer) = deployed().await;
    let outsider = funded_keypair(&client, 5_000_000_000).await;

    let copy = Keypair::new();
    let copy_path = std::env::temp_dir().join(format!("nori-test-copy-{}.json", copy.pubkey()));
    std::fs::write(
        &copy_path,
        serde_json::to_string(&copy.to_bytes().to_vec()).unwrap(),
    )
    .unwrap();
    deploy_program_at(&surfpool, &outsider, PROGRAM_SO, &copy_path);
    std::fs::remove_file(&copy_path).ok();

    let code = error_code(
        &client,
        &outsider,
        initialize_ix(&outsider.pubkey(), get_program_data_address(&copy.pubkey())),
        &[],
    )
    .await;
    assert_eq!(code, ERR_CONSTRAINT_SEEDS);
    assert!(client.get_account(&state()).await.is_err());
}

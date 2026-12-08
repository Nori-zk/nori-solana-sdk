//! The authority instructions on a local surfpool validator: only the stored
//! authority can rotate the vkey or hand the authority over, the handover
//! needs the new key to accept and drops a vkey the old key left pending,
//! each step emits its event, and the error codes the sdk and docs quote come
//! back from the program.

use {
    alloy_primitives::{Address, B256},
    anchor_lang::{
        prelude::Pubkey,
        solana_program::{
            bpf_loader_upgradeable::get_program_data_address, instruction::Instruction,
            system_program,
        },
        AnchorDeserialize, Discriminator, InstructionData, ToAccountMetas,
    },
    solana_keypair::Keypair,
    solana_rpc_client::nonblocking::rpc_client::RpcClient,
    solana_signer::Signer,
    test_utils::{deploy_program_with_cli, error_code, funded_keypair, send, Sent, Surfpool},
    token::{
        idl_types::Bytes32,
        instructions::{AuthorityTransferred, VkUpdateCancelled, VkUpdateProposed, VkUpdated},
        state::{NoriSolTokenBridge, NoriSolTokenBridgeInit},
    },
};

const PROGRAM_SO: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../target/deploy/token.so");
const NEW_VK: [u8; 32] = [0xB2; 32];

// 6000 + NoriSolTokenBridgeError variant index.
const ERR_UNAUTHORIZED_AUTHORITY: u32 = 6018;
const ERR_ZERO_VK: u32 = 6019;
const ERR_VK_UPDATE_ALREADY_PENDING: u32 = 6020;
const ERR_NO_PENDING_VK_UPDATE: u32 = 6021;
const ERR_INVALID_NEW_AUTHORITY: u32 = 6023;
const ERR_NOT_PENDING_AUTHORITY: u32 = 6024;

struct Bridge {
    // Field exists only for its Drop; must outlive the test.
    _surfpool: Surfpool,
    client: RpcClient,
    authority: Keypair,
}

fn state() -> Pubkey {
    Pubkey::find_program_address(
        &[token::constants::NORI_SOL_TOKEN_BRIDGE_STATE_SEED],
        &token::id(),
    )
    .0
}

/// Deploys and initializes the bridge; the deployer is the authority.
async fn bridge() -> Bridge {
    let surfpool = Surfpool::start().await;
    let client = surfpool.client();
    let authority = funded_keypair(&client, 5_000_000_000).await;
    deploy_program_with_cli(&surfpool, &authority, PROGRAM_SO);

    let init_values = NoriSolTokenBridgeInit {
        verified_state_root: B256::from([1u8; 32]).into(),
        latest_helios_store_input_hash: B256::from([3u8; 32]).into(),
        eth_proof_queue_address: Address::from([4u8; 20]).into(),
        eth_token_bridge_address: Address::from([5u8; 20]).into(),
        latest_head: 42,
        queue_cursor: 7,
    };
    let initialize = Instruction::new_with_bytes(
        token::id(),
        &token::instruction::Initialize { init_values }.data(),
        token::accounts::Initialize {
            payer: authority.pubkey(),
            token: Pubkey::find_program_address(
                &[token::constants::NORI_SOL_TOKEN_BRIDGE_SEED],
                &token::id(),
            )
            .0,
            state: state(),
            program_data: get_program_data_address(&token::id()),
            system_program: system_program::ID,
            token_program: anchor_spl::token::ID,
        }
        .to_account_metas(None),
    );
    send(&client, &authority, initialize, &[])
        .await
        .expect("initialize must succeed");

    Bridge {
        _surfpool: surfpool,
        client,
        authority,
    }
}

fn authority_only(signer: &Pubkey, data: impl InstructionData) -> Instruction {
    Instruction::new_with_bytes(
        token::id(),
        &data.data(),
        token::accounts::AuthorityOnly {
            authority: *signer,
            state: state(),
        }
        .to_account_metas(None),
    )
}

fn propose_vk(signer: &Pubkey, vk: [u8; 32]) -> Instruction {
    authority_only(
        signer,
        token::instruction::ProposeVkUpdate {
            new_vk: Bytes32(vk),
        },
    )
}

fn execute_vk(signer: &Pubkey) -> Instruction {
    authority_only(signer, token::instruction::ExecuteVkUpdate {})
}

fn cancel_vk(signer: &Pubkey) -> Instruction {
    authority_only(signer, token::instruction::CancelVkUpdate {})
}

fn transfer_authority(signer: &Pubkey, new_authority: Pubkey) -> Instruction {
    authority_only(
        signer,
        token::instruction::TransferAuthority { new_authority },
    )
}

fn accept_authority(signer: &Pubkey) -> Instruction {
    Instruction::new_with_bytes(
        token::id(),
        &token::instruction::AcceptAuthority {}.data(),
        token::accounts::AcceptAuthority {
            new_authority: *signer,
            state: state(),
        }
        .to_account_metas(None),
    )
}

async fn read_state(client: &RpcClient) -> NoriSolTokenBridge {
    let account = client.get_account(&state()).await.unwrap();
    *bytemuck::from_bytes(&account.data[8..8 + std::mem::size_of::<NoriSolTokenBridge>()])
}

/// The one event of type `E` the transaction emitted.
fn emitted<E: AnchorDeserialize + Discriminator>(sent: &Sent) -> E {
    let mut events = sent
        .program_data()
        .into_iter()
        .filter(|data| data.starts_with(E::DISCRIMINATOR));
    let data = events.next().expect("event emitted");
    assert!(events.next().is_none(), "event emitted once");
    E::deserialize(&mut &data[E::DISCRIMINATOR.len()..]).unwrap()
}

#[tokio::test]
async fn authority_rotates_the_vkey() {
    let b = bridge().await;
    let who = b.authority.pubkey();
    let before = read_state(&b.client).await;

    let proposed = send(&b.client, &b.authority, propose_vk(&who, NEW_VK), &[])
        .await
        .unwrap();
    let event: VkUpdateProposed = emitted(&proposed);
    assert_eq!(event.current_vk, nori_elf::NORI_SP1_HELIOS_PROGRAM_VK);
    assert_eq!(event.pending_vk, NEW_VK);
    let pending = read_state(&b.client).await;
    assert_eq!(pending.pending_nori_bridge_vk, NEW_VK);
    assert_eq!(pending.pending_vk_activation_ts, event.activation_ts);

    let executed = send(&b.client, &b.authority, execute_vk(&who), &[])
        .await
        .unwrap();
    let event: VkUpdated = emitted(&executed);
    assert_eq!(event.old_vk, nori_elf::NORI_SP1_HELIOS_PROGRAM_VK);
    assert_eq!(event.new_vk, NEW_VK);

    let after = read_state(&b.client).await;
    assert_eq!(after.nori_bridge_vk, NEW_VK);
    assert_eq!(after.pending_nori_bridge_vk, [0; 32]);
    // Nothing but the vkey moved.
    let mut expected = before;
    expected.nori_bridge_vk = NEW_VK;
    assert_eq!(bytemuck::bytes_of(&after), bytemuck::bytes_of(&expected));
}

#[tokio::test]
async fn authority_cancels_a_pending_vkey() {
    let b = bridge().await;
    let who = b.authority.pubkey();
    send(&b.client, &b.authority, propose_vk(&who, NEW_VK), &[])
        .await
        .unwrap();

    let cancelled = send(&b.client, &b.authority, cancel_vk(&who), &[])
        .await
        .unwrap();
    assert_eq!(emitted::<VkUpdateCancelled>(&cancelled).pending_vk, NEW_VK);
    let state = read_state(&b.client).await;
    assert_eq!(state.pending_nori_bridge_vk, [0; 32]);
    assert_eq!(state.nori_bridge_vk, nori_elf::NORI_SP1_HELIOS_PROGRAM_VK);

    let code = error_code(&b.client, &b.authority, execute_vk(&who), &[]).await;
    assert_eq!(code, ERR_NO_PENDING_VK_UPDATE);
}

#[tokio::test]
async fn only_the_authority_can_call_authority_instructions() {
    let b = bridge().await;
    let outsider = funded_keypair(&b.client, 1_000_000_000).await;
    let who = outsider.pubkey();

    // A pending vkey from the real authority, so execute and cancel get past
    // their own checks if the authority check were missing.
    send(
        &b.client,
        &b.authority,
        propose_vk(&b.authority.pubkey(), NEW_VK),
        &[],
    )
    .await
    .unwrap();

    for instruction in [
        propose_vk(&who, [0xC3; 32]),
        execute_vk(&who),
        cancel_vk(&who),
        transfer_authority(&who, who),
    ] {
        let code = error_code(&b.client, &outsider, instruction, &[]).await;
        assert_eq!(code, ERR_UNAUTHORIZED_AUTHORITY);
    }
    let state = read_state(&b.client).await;
    assert_eq!(state.authority, b.authority.pubkey());
    assert_eq!(state.nori_bridge_vk, nori_elf::NORI_SP1_HELIOS_PROGRAM_VK);
    assert_eq!(state.pending_nori_bridge_vk, NEW_VK);
}

#[tokio::test]
async fn authority_is_handed_over_when_the_new_key_accepts() {
    let b = bridge().await;
    let old = b.authority.pubkey();
    let new_authority = funded_keypair(&b.client, 1_000_000_000).await;
    let new = new_authority.pubkey();
    let outsider = funded_keypair(&b.client, 1_000_000_000).await;

    // The outgoing key leaves a vkey proposal behind.
    send(&b.client, &b.authority, propose_vk(&old, NEW_VK), &[])
        .await
        .unwrap();
    send(&b.client, &b.authority, transfer_authority(&old, new), &[])
        .await
        .unwrap();
    assert_eq!(read_state(&b.client).await.authority, old);

    let code = error_code(
        &b.client,
        &outsider,
        accept_authority(&outsider.pubkey()),
        &[],
    )
    .await;
    assert_eq!(code, ERR_NOT_PENDING_AUTHORITY);

    let accepted = send(&b.client, &new_authority, accept_authority(&new), &[])
        .await
        .unwrap();
    let event: AuthorityTransferred = emitted(&accepted);
    assert_eq!((event.old_authority, event.new_authority), (old, new));
    assert_eq!(emitted::<VkUpdateCancelled>(&accepted).pending_vk, NEW_VK);
    let state = read_state(&b.client).await;
    assert_eq!(state.authority, new);
    assert_eq!(state.pending_authority, Pubkey::default());
    assert_eq!(state.pending_nori_bridge_vk, [0; 32]);
    assert_eq!(state.nori_bridge_vk, nori_elf::NORI_SP1_HELIOS_PROGRAM_VK);

    // The old key is out; the new one is in.
    let code = error_code(&b.client, &b.authority, propose_vk(&old, NEW_VK), &[]).await;
    assert_eq!(code, ERR_UNAUTHORIZED_AUTHORITY);
    send(&b.client, &new_authority, propose_vk(&new, NEW_VK), &[])
        .await
        .unwrap();
}

#[tokio::test]
async fn invalid_requests_return_their_error_codes() {
    let b = bridge().await;
    let who = b.authority.pubkey();

    let code = error_code(&b.client, &b.authority, propose_vk(&who, [0; 32]), &[]).await;
    assert_eq!(code, ERR_ZERO_VK);

    send(&b.client, &b.authority, propose_vk(&who, NEW_VK), &[])
        .await
        .unwrap();
    let code = error_code(&b.client, &b.authority, propose_vk(&who, [0xC3; 32]), &[]).await;
    assert_eq!(code, ERR_VK_UPDATE_ALREADY_PENDING);

    let code = error_code(
        &b.client,
        &b.authority,
        transfer_authority(&who, Pubkey::default()),
        &[],
    )
    .await;
    assert_eq!(code, ERR_INVALID_NEW_AUTHORITY);
}

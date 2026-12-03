//! The vkey rotation and authority handover state methods, without a
//! validator. Each one must touch only its own fields: the head, roots,
//! cursors and addresses `update` and `mint` rely on stay byte-for-byte equal.

use {
    anchor_lang::{error::Error, prelude::Pubkey},
    bytemuck::Zeroable,
    token::{error::NoriSolTokenBridgeError, state::NoriSolTokenBridge},
};

const OLD_VK: [u8; 32] = [0xA1; 32];
const NEW_VK: [u8; 32] = [0xB2; 32];
const NOW: i64 = 1_800_000_000;

/// A state with every field set, so a stray write shows up in the bytes.
fn state() -> NoriSolTokenBridge {
    let mut state = NoriSolTokenBridge::zeroed();
    state.authority = Pubkey::new_from_array([1; 32]);
    state.verified_state_root = [2; 32];
    state.latest_head = 3;
    state.nori_bridge_vk = OLD_VK;
    state.latest_helios_store_input_hash = [4; 32];
    state.eth_proof_queue_address = [5; 20];
    state.eth_token_bridge_address = [6; 20];
    state.queue_cursor = 7;
    state.proof_queue_batch_count = 8;
    state
}

/// The state with only the fields a rotation or handover may change reset.
fn untouchable(state: &NoriSolTokenBridge) -> Vec<u8> {
    let mut copy = *state;
    copy.authority = Pubkey::default();
    copy.nori_bridge_vk = [0; 32];
    copy.pending_nori_bridge_vk = [0; 32];
    copy.pending_vk_activation_ts = 0;
    copy.pending_authority = Pubkey::default();
    bytemuck::bytes_of(&copy).to_vec()
}

fn assert_error<T: std::fmt::Debug>(
    result: anchor_lang::Result<T>,
    expected: NoriSolTokenBridgeError,
) {
    assert_eq!(result.unwrap_err(), Error::from(expected));
}

#[test]
fn propose_then_execute_switches_the_vkey() {
    let mut state = state();
    let before = untouchable(&state);

    assert_eq!(state.propose_vk(NEW_VK, NOW, 0).unwrap(), NOW);
    assert_eq!(state.nori_bridge_vk, OLD_VK);
    assert_eq!(state.pending_nori_bridge_vk, NEW_VK);

    assert_eq!(state.execute_vk(NOW).unwrap(), (OLD_VK, NEW_VK));
    assert_eq!(state.nori_bridge_vk, NEW_VK);
    assert_eq!(state.pending_nori_bridge_vk, [0; 32]);
    assert_eq!(state.pending_vk_activation_ts, 0);
    assert_eq!(untouchable(&state), before);
}

#[test]
fn execute_waits_for_the_delay() {
    let mut state = state();
    assert_eq!(state.propose_vk(NEW_VK, NOW, 60).unwrap(), NOW + 60);

    assert_error(
        state.execute_vk(NOW + 59),
        NoriSolTokenBridgeError::VkUpdateNotYetActive,
    );
    assert_eq!(state.nori_bridge_vk, OLD_VK);
    assert_eq!(state.execute_vk(NOW + 60).unwrap(), (OLD_VK, NEW_VK));
}

#[test]
fn zero_vkey_is_refused() {
    let mut state = state();
    assert_error(
        state.propose_vk([0; 32], NOW, 0),
        NoriSolTokenBridgeError::ZeroVk,
    );
}

#[test]
fn second_proposal_is_refused_until_cancelled() {
    let mut state = state();
    state.propose_vk(NEW_VK, NOW, 0).unwrap();
    assert_error(
        state.propose_vk([0xC3; 32], NOW, 0),
        NoriSolTokenBridgeError::VkUpdateAlreadyPending,
    );
    assert_eq!(state.pending_nori_bridge_vk, NEW_VK);

    let before = untouchable(&state);
    assert_eq!(state.cancel_vk().unwrap(), NEW_VK);
    assert_eq!(state.pending_nori_bridge_vk, [0; 32]);
    assert_eq!(state.nori_bridge_vk, OLD_VK);
    assert_eq!(untouchable(&state), before);
    state.propose_vk([0xC3; 32], NOW, 0).unwrap();
}

#[test]
fn execute_and_cancel_need_a_pending_vkey() {
    let mut state = state();
    assert_error(
        state.execute_vk(NOW),
        NoriSolTokenBridgeError::NoPendingVkUpdate,
    );
    assert_error(
        state.cancel_vk(),
        NoriSolTokenBridgeError::NoPendingVkUpdate,
    );
}

#[test]
fn authority_handover_needs_the_new_key_to_accept() {
    let mut state = state();
    let before = untouchable(&state);
    let old = state.authority;
    let new = Pubkey::new_from_array([9; 32]);

    assert_error(
        state.accept_authority(new),
        NoriSolTokenBridgeError::NotPendingAuthority,
    );
    state.propose_authority(new).unwrap();
    assert_eq!(state.authority, old);
    assert_error(
        state.accept_authority(Pubkey::new_from_array([10; 32])),
        NoriSolTokenBridgeError::NotPendingAuthority,
    );

    assert_eq!(state.accept_authority(new).unwrap(), (old, None));
    assert_eq!(state.authority, new);
    assert_eq!(state.pending_authority, Pubkey::default());
    assert_eq!(untouchable(&state), before);
}

#[test]
fn accepting_drops_the_old_authoritys_pending_vkey() {
    let mut state = state();
    let new = Pubkey::new_from_array([9; 32]);
    state.propose_vk(NEW_VK, NOW, 60).unwrap();
    state.propose_authority(new).unwrap();

    let (_, dropped) = state.accept_authority(new).unwrap();
    assert_eq!(dropped, Some(NEW_VK));
    assert_eq!(state.pending_nori_bridge_vk, [0; 32]);
    assert_eq!(state.pending_vk_activation_ts, 0);
    assert_eq!(state.nori_bridge_vk, OLD_VK);
}

#[test]
fn default_pubkey_cannot_be_the_new_authority() {
    let mut state = state();
    assert_error(
        state.propose_authority(Pubkey::default()),
        NoriSolTokenBridgeError::InvalidNewAuthority,
    );
    // With nothing pending, the default pubkey can't accept either.
    assert_error(
        state.accept_authority(Pubkey::default()),
        NoriSolTokenBridgeError::NotPendingAuthority,
    );
}

#[test]
fn a_new_proposal_replaces_the_pending_authority() {
    let mut state = state();
    let first = Pubkey::new_from_array([9; 32]);
    let second = Pubkey::new_from_array([10; 32]);
    state.propose_authority(first).unwrap();
    state.propose_authority(second).unwrap();

    assert_error(
        state.accept_authority(first),
        NoriSolTokenBridgeError::NotPendingAuthority,
    );
    state.accept_authority(second).unwrap();
    assert_eq!(state.authority, second);
}

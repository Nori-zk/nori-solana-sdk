//! Instructions only the stored `authority` can call: rotating the vkey that
//! `update` verifies proofs against, and handing the authority to another key.
//!
//! A vkey change is proposed, then executed once `VK_UPDATE_DELAY_SECS` have
//! passed (zero today, so both can go in one transaction). The authority
//! handover is two-step: the new key must accept, so control can't be handed
//! to a key nobody holds. Accepting drops any vkey the old authority left
//! pending. None of these touch the head, roots or cursors.

use anchor_lang::prelude::*;

use crate::{
    constants::*, error::NoriSolTokenBridgeError, idl_types::Bytes32, state::NoriSolTokenBridge,
};

#[event]
pub struct VkUpdateProposed {
    pub current_vk: [u8; 32],
    pub pending_vk: [u8; 32],
    pub activation_ts: i64,
}

#[event]
pub struct VkUpdated {
    pub old_vk: [u8; 32],
    pub new_vk: [u8; 32],
}

#[event]
pub struct VkUpdateCancelled {
    pub pending_vk: [u8; 32],
}

#[event]
pub struct AuthorityTransferProposed {
    pub authority: Pubkey,
    pub pending_authority: Pubkey,
}

#[event]
pub struct AuthorityTransferred {
    pub old_authority: Pubkey,
    pub new_authority: Pubkey,
}

/// Accounts for every authority-only instruction.
#[derive(Accounts)]
pub struct AuthorityOnly<'info> {
    pub authority: Signer<'info>,
    #[account(mut, seeds = [NORI_SOL_TOKEN_BRIDGE_STATE_SEED], bump)]
    pub state: AccountLoader<'info, NoriSolTokenBridge>,
}

/// Accounts for `accept_authority`, signed by the pending authority.
#[derive(Accounts)]
pub struct AcceptAuthority<'info> {
    pub new_authority: Signer<'info>,
    #[account(mut, seeds = [NORI_SOL_TOKEN_BRIDGE_STATE_SEED], bump)]
    pub state: AccountLoader<'info, NoriSolTokenBridge>,
}

/// Loads the state for writing, refusing any signer but the stored authority.
fn authorized<'a>(
    ctx: &'a Context<AuthorityOnly>,
) -> Result<std::cell::RefMut<'a, NoriSolTokenBridge>> {
    let state = ctx.accounts.state.load_mut()?;
    require_keys_eq!(
        state.authority,
        ctx.accounts.authority.key(),
        NoriSolTokenBridgeError::UnauthorizedAuthority
    );
    Ok(state)
}

pub fn handle_propose_vk_update(ctx: Context<AuthorityOnly>, new_vk: Bytes32) -> Result<()> {
    let now = Clock::get()?.unix_timestamp;
    let mut state = authorized(&ctx)?;
    let activation_ts = state.propose_vk(new_vk.0, now, VK_UPDATE_DELAY_SECS)?;
    emit!(VkUpdateProposed {
        current_vk: state.nori_bridge_vk,
        pending_vk: new_vk.0,
        activation_ts,
    });
    Ok(())
}

pub fn handle_execute_vk_update(ctx: Context<AuthorityOnly>) -> Result<()> {
    let now = Clock::get()?.unix_timestamp;
    let mut state = authorized(&ctx)?;
    let (old_vk, new_vk) = state.execute_vk(now)?;
    emit!(VkUpdated { old_vk, new_vk });
    Ok(())
}

pub fn handle_cancel_vk_update(ctx: Context<AuthorityOnly>) -> Result<()> {
    let mut state = authorized(&ctx)?;
    let pending_vk = state.cancel_vk()?;
    emit!(VkUpdateCancelled { pending_vk });
    Ok(())
}

pub fn handle_transfer_authority(ctx: Context<AuthorityOnly>, new_authority: Pubkey) -> Result<()> {
    let mut state = authorized(&ctx)?;
    state.propose_authority(new_authority)?;
    emit!(AuthorityTransferProposed {
        authority: state.authority,
        pending_authority: new_authority,
    });
    Ok(())
}

pub fn handle_accept_authority(ctx: Context<AcceptAuthority>) -> Result<()> {
    let mut state = ctx.accounts.state.load_mut()?;
    let new_authority = ctx.accounts.new_authority.key();
    let (old_authority, dropped_vk) = state.accept_authority(new_authority)?;
    if let Some(pending_vk) = dropped_vk {
        emit!(VkUpdateCancelled { pending_vk });
    }
    emit!(AuthorityTransferred {
        old_authority,
        new_authority,
    });
    Ok(())
}

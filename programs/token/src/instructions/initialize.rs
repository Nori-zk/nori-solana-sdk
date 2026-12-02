use anchor_lang::prelude::*;
use anchor_lang::solana_program::bpf_loader_upgradeable;
use anchor_spl::{token_interface::Mint as Token, token_interface::TokenInterface};

use crate::{constants::*, error::NoriSolTokenBridgeError, state::*};

#[derive(Accounts)]
pub struct Initialize<'info> {
    /// Must be the program's upgrade authority; becomes the stored `authority`.
    #[account(mut)]
    pub payer: Signer<'info>,
    // init via CPI is fine here: 200 bytes is under the 10 KiB CPI
    // creation limit; the loader then initializes the zero-copy state in
    // place (see state.rs).
    #[account(
        init,
        payer = payer,
        space = 8 + std::mem::size_of::<NoriSolTokenBridge>(),
        seeds = [NORI_SOL_TOKEN_BRIDGE_STATE_SEED],
        bump
    )]
    pub state: AccountLoader<'info, NoriSolTokenBridge>,
    #[account(
        init,
        payer = payer,
        // Mint authority is the state PDA, not a user key;
        // no key can mint unbacked tokens directly, and
        // claims are permissionless
        mint::authority = state,
        mint::freeze_authority = state,
        mint::decimals = TOKEN_DECIMALS,
        seeds = [NORI_SOL_TOKEN_BRIDGE_SEED],
        bump
    )]
    pub token: Box<InterfaceAccount<'info, Token>>,
    /// This program's ProgramData account. Checking its upgrade authority
    /// stops anyone else from initializing first and choosing the Ethereum
    /// bridge the program trusts.
    #[account(
        seeds = [crate::ID.as_ref()],
        bump,
        seeds::program = bpf_loader_upgradeable::ID,
        constraint = program_data.upgrade_authority_address == Some(payer.key())
            @ NoriSolTokenBridgeError::NotUpgradeAuthority,
    )]
    pub program_data: Account<'info, ProgramData>,
    pub system_program: Program<'info, System>,
    pub token_program: Interface<'info, TokenInterface>,
}

pub fn handle_initialize(
    ctx: Context<Initialize>,
    init_values: NoriSolTokenBridgeInit,
) -> Result<()> {
    ctx.accounts
        .state
        .load_init()?
        .apply_init((init_values, ctx.accounts.payer.key()));

    msg!("NoriSolTokenBridge initialized");

    Ok(())
}

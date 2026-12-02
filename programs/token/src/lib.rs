pub mod constants;
pub mod deposit_witness;
pub mod error;
pub mod idl_types;
pub mod instructions;
mod pda;
pub mod request_leaf_hash;
pub mod state;

use anchor_lang::prelude::*;

pub use constants::*;
pub use instructions::*;
pub use state::*;

declare_id!("EUz5RMQxYkc9zu12wpCDu9syvr4MarghoYb6jHAvdAcg");

#[program]
pub mod token {
    use super::*;

    pub fn initialize(ctx: Context<Initialize>, init_values: NoriSolTokenBridgeInit) -> Result<()> {
        crate::instructions::initialize::handle_initialize(ctx, init_values)
    }

    /// Permissionless state transition: advance the verified Ethereum
    /// light-client state by one SP1 Groth16 proof batch.
    pub fn update(ctx: Context<Update>, proof: idl_types::UpdateProof) -> Result<()> {
        crate::instructions::update::handle_update(ctx, proof)
    }

    /// Mint bridged tokens against a proven deposit (Merkle witness). The
    /// deposit's first collection key commits to sha256(recipient_pubkey);
    /// the recipient claims by signing the transaction.
    pub fn mint(
        ctx: Context<Mint>,
        deposit_witness: deposit_witness::VerifiedRequestWitnessInput,
    ) -> Result<()> {
        crate::instructions::mint::handle_mint(ctx, deposit_witness)
    }

    /// Authority only: propose the vkey `update` will verify proofs against,
    /// executable after `VK_UPDATE_DELAY_SECS`.
    pub fn propose_vk_update(
        ctx: Context<AuthorityOnly>,
        new_vk: idl_types::Bytes32,
    ) -> Result<()> {
        crate::instructions::authority::handle_propose_vk_update(ctx, new_vk)
    }

    /// Authority only: switch `update` to the pending vkey.
    pub fn execute_vk_update(ctx: Context<AuthorityOnly>) -> Result<()> {
        crate::instructions::authority::handle_execute_vk_update(ctx)
    }

    /// Authority only: drop the pending vkey.
    pub fn cancel_vk_update(ctx: Context<AuthorityOnly>) -> Result<()> {
        crate::instructions::authority::handle_cancel_vk_update(ctx)
    }

    /// Authority only: name the key that may take over the authority.
    pub fn transfer_authority(ctx: Context<AuthorityOnly>, new_authority: Pubkey) -> Result<()> {
        crate::instructions::authority::handle_transfer_authority(ctx, new_authority)
    }

    /// Signed by the pending authority: take over the authority.
    pub fn accept_authority(ctx: Context<AcceptAuthority>) -> Result<()> {
        crate::instructions::authority::handle_accept_authority(ctx)
    }
}

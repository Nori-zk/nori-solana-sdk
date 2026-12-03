use crate::{
    error::NoriSolTokenBridgeError,
    idl_types::{Bytes32, EthAddress},
};
use anchor_lang::prelude::*;
use nori_sp1_helios_primitives::types::ProofOutputs;

/// One committed proof queue batch, stored append-only in its own PDA at
/// `[NORI_SOL_TOKEN_BRIDGE_PROOF_QUEUE_BATCH_SEED, index.to_le_bytes()]`.
/// Indices are contiguous from 0 and only updates whose batch drained at
/// least one request create an entry, so clients can search entries by index
/// for the batch whose cursor range covers a request id.
#[account]
#[derive(InitSpace)]
pub struct ProofRequestRootEntry {
    pub root: [u8; 32],           // 32 bytes
    pub output_block_number: u64, // 8 bytes
    pub input_queue_cursor: u64,  // 8 bytes
    pub output_queue_cursor: u64, // 8 bytes
}

// Zero-copy layout: handlers access the state by reference directly in
// account memory. All fields are fixed-size and ordered so the struct is
// padding-free (a bytemuck::Pod requirement).
#[account(zero_copy)]
#[repr(C)]
pub struct NoriSolTokenBridge {
    pub authority: Pubkey,
    pub verified_state_root: [u8; 32],
    pub latest_head: u64,
    pub nori_bridge_vk: [u8; 32],
    pub latest_helios_store_input_hash: [u8; 32],
    pub eth_proof_queue_address: [u8; 20],
    pub eth_token_bridge_address: [u8; 20],
    pub queue_cursor: u64,
    pub proof_queue_batch_count: u64,
    /// Vkey the authority has proposed; all zero when none is pending.
    pub pending_nori_bridge_vk: [u8; 32],
    /// Unix time from which the pending vkey can be executed.
    pub pending_vk_activation_ts: i64,
    /// Key the authority is being handed to; `Pubkey::default()` when none.
    pub pending_authority: Pubkey,
    /// Room for later fields without resizing the account. Stays zero, so a
    /// field carved out of it must read zero as "unset".
    pub reserved: [u8; 128],
}

// Account size is part of the deployed layout: change it deliberately.
const _: () = assert!(std::mem::size_of::<NoriSolTokenBridge>() == 392);

/// Instruction arguments for `initialize` (~120 bytes — fine on stack).
/// Written into the zeroed state account field by field.
#[derive(AnchorSerialize, AnchorDeserialize, Clone)]
pub struct NoriSolTokenBridgeInit {
    pub verified_state_root: Bytes32,
    pub latest_helios_store_input_hash: Bytes32,
    pub eth_proof_queue_address: EthAddress,
    pub eth_token_bridge_address: EthAddress,
    /// Beacon slot of the state the bridge starts from. The first accepted
    /// `update` must have `input_slot == latest_head`, so this pins where the
    /// proven chain resumes.
    pub latest_head: u64,
    pub queue_cursor: u64,
}

impl NoriSolTokenBridge {
    pub fn apply_init(&mut self, (init, authority): (NoriSolTokenBridgeInit, Pubkey)) {
        self.authority = authority;
        self.latest_head = init.latest_head;
        self.verified_state_root = init.verified_state_root.into();
        self.nori_bridge_vk = nori_elf::NORI_SP1_HELIOS_PROGRAM_VK;
        self.latest_helios_store_input_hash = init.latest_helios_store_input_hash.into();
        self.eth_proof_queue_address = init.eth_proof_queue_address.into();
        self.eth_token_bridge_address = init.eth_token_bridge_address.into();
        self.queue_cursor = init.queue_cursor;
        self.proof_queue_batch_count = 0;
        self.pending_nori_bridge_vk = [0; 32];
        self.pending_vk_activation_ts = 0;
        self.pending_authority = Pubkey::default();
        self.reserved = [0; 128];
    }

    /// Records `new_vk` as pending, executable from `now + delay`; returns
    /// that activation time.
    pub fn propose_vk(&mut self, new_vk: [u8; 32], now: i64, delay: i64) -> Result<i64> {
        require!(new_vk != [0; 32], NoriSolTokenBridgeError::ZeroVk);
        require!(
            self.pending_nori_bridge_vk == [0; 32],
            NoriSolTokenBridgeError::VkUpdateAlreadyPending
        );
        let activation_ts = now.saturating_add(delay);
        self.pending_nori_bridge_vk = new_vk;
        self.pending_vk_activation_ts = activation_ts;
        Ok(activation_ts)
    }

    /// Makes the pending vkey the one `update` verifies against; returns the
    /// old and new vkey.
    pub fn execute_vk(&mut self, now: i64) -> Result<([u8; 32], [u8; 32])> {
        let new_vk = self.pending_nori_bridge_vk;
        require!(
            new_vk != [0; 32],
            NoriSolTokenBridgeError::NoPendingVkUpdate
        );
        require!(
            now >= self.pending_vk_activation_ts,
            NoriSolTokenBridgeError::VkUpdateNotYetActive
        );
        let old_vk = std::mem::replace(&mut self.nori_bridge_vk, new_vk);
        self.clear_pending_vk();
        Ok((old_vk, new_vk))
    }

    /// Drops the pending vkey; returns it.
    pub fn cancel_vk(&mut self) -> Result<[u8; 32]> {
        let pending_vk = self.pending_nori_bridge_vk;
        require!(
            pending_vk != [0; 32],
            NoriSolTokenBridgeError::NoPendingVkUpdate
        );
        self.clear_pending_vk();
        Ok(pending_vk)
    }

    fn clear_pending_vk(&mut self) {
        self.pending_nori_bridge_vk = [0; 32];
        self.pending_vk_activation_ts = 0;
    }

    /// Names the key that may accept the authority. Replaces any earlier
    /// proposal.
    pub fn propose_authority(&mut self, new_authority: Pubkey) -> Result<()> {
        require!(
            new_authority != Pubkey::default(),
            NoriSolTokenBridgeError::InvalidNewAuthority
        );
        self.pending_authority = new_authority;
        Ok(())
    }

    /// Hands the authority to `signer` if it is the pending authority, and
    /// drops any vkey the old authority left pending, so the new one starts
    /// with nothing pending. Returns the old authority and the dropped vkey.
    pub fn accept_authority(&mut self, signer: Pubkey) -> Result<(Pubkey, Option<[u8; 32]>)> {
        require!(
            self.pending_authority != Pubkey::default() && signer == self.pending_authority,
            NoriSolTokenBridgeError::NotPendingAuthority
        );
        let old_authority = std::mem::replace(&mut self.authority, signer);
        self.pending_authority = Pubkey::default();
        let dropped_vk = (self.pending_nori_bridge_vk != [0; 32]).then(|| {
            let pending_vk = self.pending_nori_bridge_vk;
            self.clear_pending_vk();
            pending_vk
        });
        Ok((old_authority, dropped_vk))
    }

    /// Applies the update's commitments. When the update's batch drained at
    /// least one request, reserves the next proof queue batch index and
    /// returns it with the entry the caller must store at that index's PDA;
    /// an update with an empty batch only advances the head and returns `None`.
    pub fn apply_update(&mut self, outputs: &ProofOutputs) -> Option<(u64, ProofRequestRootEntry)> {
        // Update commitments
        self.latest_head = outputs.output_slot;
        self.latest_helios_store_input_hash = outputs.output_store_hash.into();
        self.verified_state_root = outputs.execution_state_root.into();
        self.queue_cursor = outputs.output_queue_cursor;

        // Reserve the next proof queue batch index for a non-empty batch
        (outputs.output_queue_cursor != outputs.input_queue_cursor).then(|| {
            let proof_queue_batch_index = self.proof_queue_batch_count;
            self.proof_queue_batch_count += 1;
            let proof_request_root_entry = ProofRequestRootEntry {
                root: outputs.verified_requests_root.into(),
                input_queue_cursor: outputs.input_queue_cursor,
                output_queue_cursor: outputs.output_queue_cursor,
                output_block_number: outputs.output_block_number,
            };
            (proof_queue_batch_index, proof_request_root_entry)
        })
    }
}

#[account]
#[derive(InitSpace)]
pub struct NoriSolTokenAccountStorage {
    pub minted_so_far: u64,
}

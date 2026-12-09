import { define, type StateUnion } from '@yaw-rx/ystate';
import type {
    TransitionNoticeExtensionBridgeHeadAdvanced,
    TransitionNoticeExtensionBridgeHeadJobCreated,
    TransitionNoticeExtensionBridgeHeadJobFailed,
    TransitionNoticeExtensionBridgeHeadJobSucceeded,
    TransitionNoticeExtensionEthProcessorTransactionFinalizationFailed,
    TransitionNoticeExtensionEthProcessorTransactionFinalizationSucceeded,
    TransitionNoticeExtensionEthProcessorTransactionSubmitFailed,
    TransitionNoticeExtensionEthProcessorTransactionSubmitSucceeded,
    TransitionNoticeExtensionEthProcessorTransactionSubmitting,
} from '@nori-zk/pts-types';
import { type AsNodeData } from '../../utils/machines.js';

const noJobCreated: AsNodeData<TransitionNoticeExtensionBridgeHeadJobCreated> = {
    job_id: 0,
    input_slot: 0,
    input_block_number: 0,
    input_store_hash: '',
    input_queue_cursor: 0,
    expected_output_slot: 0,
    expected_output_block_number: 0,
    expected_output_queue_cursor: 0,
};
const noJobSucceeded: AsNodeData<TransitionNoticeExtensionBridgeHeadJobSucceeded> = {
    job_id: 0,
    input_slot: 0,
    input_block_number: 0,
    input_store_hash: '',
    input_queue_cursor: 0,
    output_slot: 0,
    output_block_number: 0,
    output_store_hash: '',
    output_queue_cursor: 0,
    execution_state_root: '',
    verified_requests_root: '',
    next_sync_committee_hash: '',
    proof_request_queue_address: '',
    verified_requests: [],
    elapsed_sec: 0,
};
const noJobFailed: AsNodeData<TransitionNoticeExtensionBridgeHeadJobFailed> = {
    job_id: 0,
    input_slot: 0,
    input_block_number: 0,
    input_store_hash: '',
    input_queue_cursor: 0,
    expected_output_slot: 0,
    expected_output_block_number: 0,
    expected_output_queue_cursor: 0,
    error: '',
    elapsed_sec: 0,
    n_job_in_buffer: 0,
};
const noTransactionSubmitting: AsNodeData<TransitionNoticeExtensionEthProcessorTransactionSubmitting> = {
    input_slot: 0,
    input_block_number: 0,
    input_store_hash: '',
    input_queue_cursor: 0,
    output_slot: 0,
    output_block_number: 0,
    output_store_hash: '',
    output_queue_cursor: 0,
    execution_state_root: '',
};
const noTransactionSubmitSucceeded: AsNodeData<TransitionNoticeExtensionEthProcessorTransactionSubmitSucceeded> = {
    ...noTransactionSubmitting,
    elapsed_sec: 0,
    tx_hash: '',
};
const noTransactionSubmitFailed: AsNodeData<TransitionNoticeExtensionEthProcessorTransactionSubmitFailed> = {
    ...noTransactionSubmitting,
    elapsed_sec: 0,
    error: '',
};
const noTransactionFinalizationSucceeded: AsNodeData<TransitionNoticeExtensionEthProcessorTransactionFinalizationSucceeded> = {
    ...noTransactionSubmitting,
    elapsed_sec: 0,
    tx_hash: '',
};
const noTransactionFinalizationFailed: AsNodeData<TransitionNoticeExtensionEthProcessorTransactionFinalizationFailed> = {
    ...noTransactionSubmitting,
    elapsed_sec: 0,
    error: '',
    tx_hash: '',
};
const noBridgeHeadAdvanced: AsNodeData<TransitionNoticeExtensionBridgeHeadAdvanced> = { slot: 0, store_hash: '', queue_cursor: 0 };

/**
 * Nori's prover pipeline, as its transition notices report it: a loop, one
 * job at a time. Each node is a notice and carries that notice's extension,
 * as Nori sent it.
 *
 * - The loop: `BridgeHeadJobCreated` → `BridgeHeadJobSucceeded` (its
 *   `verified_requests` are the batch) → `EthProcessorTransactionSubmitting`
 *   → `…SubmitSucceeded` (its `tx_hash`) → `…FinalizationSucceeded` →
 *   `BridgeHeadAdvanced` → the next `BridgeHeadJobCreated`.
 * - `BridgeHeadJobFailed`: the proof is staged again (`BridgeHeadJobCreated`).
 * - `…SubmitFailed` or `…FinalizationFailed`: the bridge head checks the Nori
 *   program on Solana. Still aligned, it stages the job again
 *   (`BridgeHeadJobCreated`); moved on, it advances to it (`BridgeHeadAdvanced`).
 */
export const NoriBridgeInfraTransitionGraph = define({
    nodes: {
        BridgeHeadJobCreated: noJobCreated,
        BridgeHeadJobSucceeded: noJobSucceeded,
        BridgeHeadJobFailed: noJobFailed,
        EthProcessorTransactionSubmitting: noTransactionSubmitting,
        EthProcessorTransactionSubmitSucceeded: noTransactionSubmitSucceeded,
        EthProcessorTransactionSubmitFailed: noTransactionSubmitFailed,
        EthProcessorTransactionFinalizationSucceeded: noTransactionFinalizationSucceeded,
        EthProcessorTransactionFinalizationFailed: noTransactionFinalizationFailed,
        BridgeHeadAdvanced: noBridgeHeadAdvanced,
    },
    edges: {
        // ---- the loop
        jobSucceeded: { from: 'BridgeHeadJobCreated', to: 'BridgeHeadJobSucceeded', on: 'jobSucceeded.next' },
        submitting: { from: 'BridgeHeadJobSucceeded', to: 'EthProcessorTransactionSubmitting', on: 'transactionSubmitting.next' },
        submitSucceeded: { from: 'EthProcessorTransactionSubmitting', to: 'EthProcessorTransactionSubmitSucceeded', on: 'transactionSubmitSucceeded.next' },
        finalizationSucceeded: { from: 'EthProcessorTransactionSubmitSucceeded', to: 'EthProcessorTransactionFinalizationSucceeded', on: 'transactionFinalizationSucceeded.next' },
        headAdvanced: { from: 'EthProcessorTransactionFinalizationSucceeded', to: 'BridgeHeadAdvanced', on: 'headAdvanced.next' },
        nextJobCreated: { from: 'BridgeHeadAdvanced', to: 'BridgeHeadJobCreated', on: 'jobCreated.next' },

        // ---- the proof failed: staged again
        jobFailed: { from: 'BridgeHeadJobCreated', to: 'BridgeHeadJobFailed', on: 'jobFailed.next' },
        jobRestaged: { from: 'BridgeHeadJobFailed', to: 'BridgeHeadJobCreated', on: 'jobCreated.next' },

        // ---- the submit or finalization failed: staged again while aligned, otherwise realigned
        submitFailed: { from: 'EthProcessorTransactionSubmitting', to: 'EthProcessorTransactionSubmitFailed', on: 'transactionSubmitFailed.next' },
        jobRestagedAfterSubmitFailed: { from: 'EthProcessorTransactionSubmitFailed', to: 'BridgeHeadJobCreated', on: 'jobCreated.next' },
        realignedAfterSubmitFailed: { from: 'EthProcessorTransactionSubmitFailed', to: 'BridgeHeadAdvanced', on: 'headAdvanced.next' },
        finalizationFailed: { from: 'EthProcessorTransactionSubmitSucceeded', to: 'EthProcessorTransactionFinalizationFailed', on: 'transactionFinalizationFailed.next' },
        jobRestagedAfterFinalizationFailed: { from: 'EthProcessorTransactionFinalizationFailed', to: 'BridgeHeadJobCreated', on: 'jobCreated.next' },
        realignedAfterFinalizationFailed: { from: 'EthProcessorTransactionFinalizationFailed', to: 'BridgeHeadAdvanced', on: 'headAdvanced.next' },
    },
});

/** Nori's pipeline state: a node of the graph and its notice's extension. */
export type NoriBridgeInfraTransitionState = StateUnion<typeof NoriBridgeInfraTransitionGraph.nodes>;

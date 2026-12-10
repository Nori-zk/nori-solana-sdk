import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections.js';
import { transactionFollowOf } from '../rpc/eth/transactionFollow.js';
import type {
    NotCoveredByProgramProofRequestSnapshot,
    ProofAvailableProofRequestSnapshot,
    UndeterminedProofRequestSnapshot,
    UnprocessedProofRequestSnapshot,
} from './getProofRequestStateSnapshot.js';
import { ProofRequestState } from './types.js';

const noSnapshot: UndeterminedProofRequestSnapshot | UnprocessedProofRequestSnapshot = { state: ProofRequestState.Undetermined };
const noProofAvailableSnapshot: ProofAvailableProofRequestSnapshot = {
    state: ProofRequestState.ProofAvailable,
    requestId: 0n,
    requestBlockNumber: 0n,
    queueCursor: 0n,
    proofQueueBatchIndex: 0n,
    proofQueueBatchAddress: '',
    root: '',
    inputQueueCursor: 0n,
    outputQueueCursor: 0n,
    outputBlockNumber: 0n,
    previousOutputBlockNumber: -1n, // sentinel: no previous proof queue batch (first-ever batch)
    indexInBatch: 0n,
};
const noNotCoveredSnapshot: NotCoveredByProgramProofRequestSnapshot = {
    state: ProofRequestState.NotCoveredByProgram,
    requestId: 0n,
    requestBlockNumber: 0n,
    queueCursor: 0n,
    proofQueueBatchCount: 0n,
};

const { nodes, edges } = readThroughConnectionsOf({
    proofRequestTxHash: '',
    transaction: transactionFollowOf(''),
    snapshot: noSnapshot,
});

/**
 * Follows one Ethereum proof request until a committed proof queue batch on
 * Solana covers it: its snapshot, read through the connections
 * (`readThroughConnectionsOf`), until the proof is available.
 * `proofRequestTxHash`, the transaction that enqueued the request, is its
 * starting data, carried by every node.
 *
 * - `loading` looks the request up from the transaction that enqueued it.
 *   A transaction that is not mined yet is not a failure: the snapshot
 *   stays `undetermined`, and `transaction` holds the transaction as the
 *   last read found it (`transactionFollow$`).
 * - `current` holds the snapshot while no batch covers the request. An
 *   `undetermined` one is looked up again, and an `unprocessed` one read
 *   again (`refreshing`), every poll interval or recheck signal.
 * - A read that finds a committed batch covering the request moves to
 *   `proofAvailable` (`discoveredProofAvailable` from `loading`,
 *   `proofRequestCommitted` from `refreshing`), which holds the snapshot
 *   with that batch. It is terminal: batches are append-only, so the request
 *   stays covered.
 * - A read that finds the request dequeued before the program's first
 *   committed batch enters `notCoveredByProgram`
 *   (`discoveredNotCoveredByProgram` from `loading`, `foundNotCoveredByProgram`
 *   from `refreshing`): the queue's history from before the program, which no
 *   batch of this program will ever cover. It is terminal.
 * - The enqueuing transaction never mined: `transactionReplaced` once its
 *   sender's mined nonce moved past its own. It is terminal: the request was
 *   never enqueued.
 */
export const ProofRequestStateGraph = define({
    nodes: {
        ...nodes,
        proofAvailable: {
            proofRequestTxHash: '',
            snapshot: noProofAvailableSnapshot,
        },
        notCoveredByProgram: { proofRequestTxHash: '', snapshot: noNotCoveredSnapshot },
        transactionReplaced: { proofRequestTxHash: '', transaction: transactionFollowOf('') },
    },
    edges: {
        ...edges,
        discoveredProofAvailable: { from: 'loading', to: 'proofAvailable', on: 'proven.next' },
        proofRequestCommitted: { from: 'refreshing', to: 'proofAvailable', on: 'proven.next' },
        discoveredNotCoveredByProgram: { from: 'loading', to: 'notCoveredByProgram', on: 'notCoveredByProgram.next' },
        foundNotCoveredByProgram: { from: 'refreshing', to: 'notCoveredByProgram', on: 'notCoveredByProgram.next' },
        replacedOnFirstRead: { from: 'loading', to: 'transactionReplaced', on: 'transactionReplaced.next' },
        replacedOnRefresh: { from: 'refreshing', to: 'transactionReplaced', on: 'transactionReplaced.next' },
    },
});

export type ProofRequestStateNodeUnion = StateUnion<typeof ProofRequestStateGraph.nodes>;

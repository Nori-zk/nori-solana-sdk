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

/**
 * One Ethereum proof request's snapshot, read through the connections
 * (`readThroughConnectionsOf`) and kept current: the read the proof request
 * machine owns (`ProofRequestStateGraph`), which decides where each snapshot
 * read takes it. `proofRequestTxHash`, the transaction that enqueued the
 * request, is its starting data.
 *
 * - `loading` looks the request up from the transaction that enqueued it.
 *   While that transaction is not mined, the snapshot is `undetermined`,
 *   and `transaction` holds the transaction as the last read found it
 *   (`transactionFollow$`).
 * - `current` holds the snapshot. An `undetermined` one is looked up again,
 *   and an `unprocessed` one read again from the bridge (`refreshing`),
 *   every poll interval or recheck signal. A `proofAvailable` or
 *   `notCoveredByProgram` one, or one whose transaction was replaced, is not
 *   read again.
 */
export const ProofRequestSnapshotGraph = define(
    readThroughConnectionsOf({
        proofRequestTxHash: '',
        transaction: transactionFollowOf(''),
        snapshot: { state: ProofRequestState.Undetermined } as
            | UndeterminedProofRequestSnapshot
            | UnprocessedProofRequestSnapshot
            | ProofAvailableProofRequestSnapshot
            | NotCoveredByProgramProofRequestSnapshot,
    })
);

/** The proof request snapshot's state: a node of the graph and its data. */
export type ProofRequestSnapshotState = StateUnion<typeof ProofRequestSnapshotGraph.nodes>;

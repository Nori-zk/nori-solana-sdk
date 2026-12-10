import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections.js';
import type { ProofQueueBatchSummary } from '../rpc/solana/proofQueueBatchSummaries.js';

const noTarget: string | undefined = undefined;

/** A committed batch in view, with the filtered contract's request ids in it when there is a filter. */
export interface ShownProofQueueBatch extends ProofQueueBatchSummary {
    /** The filtered contract's request ids in this batch; `undefined` without a filter. */
    matching: bigint[] | undefined;
}

/** The newest committed batches. */
export interface ProofQueueBatchesView {
    /** How many batches the bridge holds. */
    batchCount: bigint;
    /** The first request id no batch covers yet. */
    queueCursor: bigint;
    /** The newest batches, newest first; with a filter, only those holding its requests. */
    batches: ShownProofQueueBatch[];
}

/** The view before the first read. */
export const EMPTY_PROOF_QUEUE_BATCHES_VIEW: ProofQueueBatchesView = {
    batchCount: 0n,
    queueCursor: 0n,
    batches: [],
};

/**
 * A live view of the bridge's newest proof queue batches, for every
 * submitting address or one: the view read through the connections and kept
 * current (`readThroughConnectionsOf`). `loading` and `refreshing` take the
 * bridge's state from its machine once it is `current`, and read the newest
 * batches (or, with a filter, the batches holding the address's newest
 * proven requests, from Ethereum's logs up to the latest block the Ethereum
 * blocks machine holds), reading only the batches the view does not hold
 * yet. A source that fails fails the read. A refresh is due when the
 * bridge's batch count or queue cursor changes, when the bridge state waits
 * for a connection or fails, and on each recheck signal (e.g. Nori's stage
 * changing on its websocket). The requests no batch covers yet are
 * `ProofQueueWaitingGraph`'s. `target`, the submitting address it is
 * filtered on (`undefined` for every address), is its starting data.
 */
export const ProofQueueBatchesGraph = define(
    readThroughConnectionsOf({ target: noTarget, view: EMPTY_PROOF_QUEUE_BATCHES_VIEW })
);

/** The live view's state: a node of the graph and its data. */
export type ProofQueueBatchesState = StateUnion<typeof ProofQueueBatchesGraph.nodes>;

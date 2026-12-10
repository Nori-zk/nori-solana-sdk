import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections.js';
import type { EnqueuedProofRequest } from '../rpc/eth/enqueuedProofRequests.js';

const noTarget: string | undefined = undefined;
const noBlockReadTo: number | undefined = undefined;

/** The proof requests no committed batch covers yet, and where the queue and Ethereum were when they were read. */
export interface ProofQueueWaiting {
    /** The requests no batch covers yet, oldest first; with a filter, only its own. */
    requests: EnqueuedProofRequest[];
    /** The queue's `head` at `latestBlock`: how many requests have ever been enqueued. */
    head: bigint;
    /** The bridge's queue cursor: the first request id no batch covers yet. */
    queueCursor: bigint;
    /** The last block whose `ProofRequested` logs are in `requests`; `undefined` before the first read. */
    blockReadTo: number | undefined;
    /** Ethereum's finalized block, which a waiting request must be at or below to be proven. */
    finalizedBlock: number;
    /** Ethereum's latest block when they were read. */
    latestBlock: number;
}

/** The waiting requests before the first read. */
export const EMPTY_PROOF_QUEUE_WAITING: ProofQueueWaiting = {
    requests: [],
    head: 0n,
    queueCursor: 0n,
    blockReadTo: noBlockReadTo,
    finalizedBlock: 0,
    latestBlock: 0,
};

/**
 * The proof requests no committed batch covers yet, for every submitting
 * address or one, read through the connections and kept current
 * (`readThroughConnectionsOf`). `loading` and `refreshing` take the bridge's
 * queue cursor and Ethereum's latest and finalized blocks from their
 * machines once those are `current`, and read the queue's `head` at the
 * latest block: when it is the queue cursor, nothing waits and no log is
 * read. Otherwise the `ProofRequested` logs are read from the block after
 * the last one read (`blockReadTo`), keeping the requests still at or above
 * the queue cursor; the first read starts after the newest committed batch's
 * output block, as every request no batch covers was enqueued after it. A
 * refresh is due when the bridge's batch count or queue cursor changes, on
 * each Ethereum block past the latest one read, when a source waits for a
 * connection or fails, and on each recheck signal. `target`, the submitting
 * address it is filtered on (`undefined` for every address), is its starting
 * data.
 */
export const ProofQueueWaitingGraph = define(
    readThroughConnectionsOf({ target: noTarget, waiting: EMPTY_PROOF_QUEUE_WAITING })
);

/** The waiting requests' state: a node of the graph and its data. */
export type ProofQueueWaitingState = StateUnion<typeof ProofQueueWaitingGraph.nodes>;

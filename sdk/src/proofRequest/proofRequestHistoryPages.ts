import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections.js';
import type { ProofRequestHistoryEntry } from './fetchProofRequestHistory.js';
import type { ProofRequestHistoryCursor } from '../rpc/eth/proofRequestsByTarget.js';

const noLoaded: ProofRequestHistoryEntry[] = [];
const noCursor: ProofRequestHistoryCursor | undefined = undefined;

/**
 * The pages of a submitting address's proof requests loaded so far, read
 * through the connections (`readThroughConnectionsOf`): the read the paged
 * history owns (`ProofRequestHistoryGraph`), which decides whether each page
 * read was the last. `target`, the submitting address, is its starting data.
 *
 * - `loading` reads the first page; `current` holds the requests loaded so
 *   far and the cursor after them; each `loadMore` reads the next page
 *   (`refreshing`), appended to `loaded`.
 * - Once a page leaves no cursor, the block range is exhausted, and no page
 *   is read again.
 */
export const ProofRequestHistoryPagesGraph = define(
    readThroughConnectionsOf({
        target: '',
        loaded: noLoaded,
        cursor: noCursor,
    })
);

/** The history pages' state: a node of the graph and its data. */
export type ProofRequestHistoryPagesState = StateUnion<typeof ProofRequestHistoryPagesGraph.nodes>;

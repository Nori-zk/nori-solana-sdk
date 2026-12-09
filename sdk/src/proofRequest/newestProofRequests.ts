import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections.js';
import type { ProofRequestHistoryEntry } from './fetchProofRequestHistory.js';

const noView: ProofRequestHistoryEntry[] = [];

/**
 * A submitting address's newest N proof requests, newest first, read through
 * the connections (`readThroughConnectionsOf`) and kept current: the read the
 * live view owns (`LatestProofRequestsGraph`), which decides whether each
 * refresh lost a request to a reorg. `target`, the submitting address, is
 * its starting data.
 *
 * - `loading` reads the newest N from `fromBlock` up to Ethereum's block on
 *   the clock.
 * - `refreshing` reads again from the oldest block of the requests it holds
 *   up to Ethereum's block on the clock, every interval or recheck signal.
 */
export const NewestProofRequestsGraph = define(
    readThroughConnectionsOf({
        target: '',
        view: noView,
        oldestBlock: 0,
    })
);

/** The newest proof requests' state: a node of the graph and its data. */
export type NewestProofRequestsState = StateUnion<typeof NewestProofRequestsGraph.nodes>;

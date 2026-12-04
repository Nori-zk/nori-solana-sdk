import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections.js';

/**
 * Ethereum's latest finalized block, read through the Ethereum connection
 * (`readThroughConnectionsOf`): read at once, then again on each new block.
 * `timestamp` is in unix seconds.
 */
export const FinalizedBlockGraph = define(readThroughConnectionsOf({ blockNumber: 0, timestamp: 0 }));

/** The finalized block's state: a node of the graph and its data. */
export type FinalizedBlockState = StateUnion<typeof FinalizedBlockGraph.nodes>;

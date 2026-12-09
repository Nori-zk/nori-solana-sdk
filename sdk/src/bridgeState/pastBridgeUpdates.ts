import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections.js';
import { type BridgeUpdate } from '../rpc/solana/bridgeUpdates.js';

const noUpdates: BridgeUpdate[] = [];

/**
 * The bridge's updates that had already landed when the machine started,
 * read once through the Solana connection (`readThroughConnectionsOf`) and
 * never again. `updates` holds them oldest first. `historyEnded` is true when
 * the node's history ran out before enough were found, which on a bridge
 * that updates every few minutes means it has not updated for hours.
 */
export const PastBridgeUpdatesGraph = define(
    readThroughConnectionsOf({ updates: noUpdates, historyEnded: false })
);

/** The past bridge updates' state: a node of the graph and its data. */
export type PastBridgeUpdatesState = StateUnion<typeof PastBridgeUpdatesGraph.nodes>;

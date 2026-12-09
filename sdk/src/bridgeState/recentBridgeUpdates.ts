import { define, type StateUnion } from '@yaw-rx/ystate';
import { NEVER, type Observable } from 'rxjs';
import { type RpcConnection } from '../proofRequest/connectedRead.js';
import { type BridgeUpdate } from '../rpc/solana/bridgeUpdates.js';

const noUpdates: BridgeUpdate[] = [];
const noUnavailableRpcDependencies$: Observable<RpcConnection[]> = NEVER;

/** This graph holds the bridge's most recent updates. */
export const RecentBridgeUpdatesGraph = define({
    nodes: {
        // We don't know the updates yet: the past updates haven't been read, or an RPC we depend on is unavailable. It keeps the updates already held, so none are lost while it waits.
        // unavailableRpcDependencies$ names the RPC dependencies whose probe has found them disconnected, as that changes;
        // empty while it waits only for the past updates.
        undetermined: {
            updates: noUpdates,
            historyEnded: false,
            unavailableRpcDependencies$: noUnavailableRpcDependencies$,
        },
        // The most recent updates, oldest first, bounded in number. historyEnded is true when the node's history ran out before enough past updates were found.
        holdingRecentBridgeUpdates: { updates: noUpdates, historyEnded: false },
    },
    edges: {
        pastBridgeUpdatesRead: { from: 'undetermined', to: 'holdingRecentBridgeUpdates', on: 'pastBridgeUpdatesRead.next' },
        anotherBridgeUpdateLanded: { from: 'holdingRecentBridgeUpdates', to: 'holdingRecentBridgeUpdates', on: 'anotherBridgeUpdateLanded.next' },
        rpcDependencyBecameUnavailableWhileHoldingRecentBridgeUpdates: { from: 'holdingRecentBridgeUpdates', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
    },
});

/** The recent bridge updates' state: a node of the graph and its data. */
export type RecentBridgeUpdatesState = StateUnion<typeof RecentBridgeUpdatesGraph.nodes>;

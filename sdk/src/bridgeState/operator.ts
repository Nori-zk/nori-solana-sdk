import { define, type StateUnion } from '@yaw-rx/ystate';
import { NEVER, type Observable } from 'rxjs';
import { type RpcConnection } from '../proofRequest/connectedRead.js';

const noUnavailableRpcDependencies$: Observable<RpcConnection[]> = NEVER;
const noOffAverageMs$: Observable<number> = NEVER;
const noOffAverageSd$: Observable<number> = NEVER;

/** This graph says whether the bridge's operators are making progress. */
export const OperatorGraph = define({
    nodes: {
        // We don't know yet: the bridge state or the samples haven't been read, or an RPC we depend on is unavailable.
        // unavailableRpcDependencies$ names the RPC dependencies whose probe has found them disconnected, as that changes;
        // empty while it waits only for its reads.
        undetermined: { unavailableRpcDependencies$: noUnavailableRpcDependencies$ },
        // Updates are landing about as often as they usually do.
        progressing: {},
        // The next update is later than usual. It became due at dueAtMs, meanMs after the last update landed
        // (updates usually land meanMs apart, with a standard deviation of sdMs). offAverageMs$ and offAverageSd$ count how far past the mean it is now,
        // in milliseconds and in standard deviations.
        lagging: {
            dueAtMs: 0,
            meanMs: 0,
            sdMs: 0,
            offAverageMs$: noOffAverageMs$,
            offAverageSd$: noOffAverageSd$,
        },
    },
    edges: {
        foundProgressing: { from: 'undetermined', to: 'progressing', on: 'progressing.next' },
        foundLagging: { from: 'undetermined', to: 'lagging', on: 'laggingThresholdCrossed.next' },

        laggingThresholdCrossed: { from: 'progressing', to: 'lagging', on: 'laggingThresholdCrossed.next' },
        updateLandedWhileLagging: { from: 'lagging', to: 'progressing', on: 'updateLanded.next' },

        rpcDependencyBecameUnavailableWhileProgressing: { from: 'progressing', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
        rpcDependencyBecameUnavailableWhileLagging: { from: 'lagging', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
    },
});

/** The operators' state: a node of the graph and its data. */
export type OperatorState = StateUnion<typeof OperatorGraph.nodes>;

import { type RunningMachineSet } from '@yaw-rx/ystate';
import { isNode } from '@yaw-rx/ystate/selectors';
import { filter, map, merge } from 'rxjs';
import { NetworkGraph } from './network2.js';
import { checkEndedIn$, firstCheckEnded$ } from './probe/connectionProbeOutcomes2.js';
import { type ConnectionProbeMachine } from './probe/connectionProbe.impl2.js';
import { browserEvent$ } from './probe/probes/network/testEndpointsProbe.impl2.js';

/** The running network machine. Its owner ends it with `stop()`. */
export type NetworkMachine = RunningMachineSet<typeof NetworkGraph.nodes, typeof NetworkGraph.edges>;

/**
 * Starts the network machine (`NetworkGraph`), driven by the network's
 * probe, `network.connectionProbe`: the union of every configured
 * connection's probe and the fallback loop's. The machine tests nothing
 * itself; the probe's checks are its environment.
 *
 * - `checking` waits for the probe's first check to end: passed, it is
 *   `online`; failed, `offline`. A check that ended before the machine
 *   started counts.
 * - `online`: each check the probe passes is the `stillOnline` self-loop,
 *   carrying when it was checked. A check it fails, or the browser's
 *   `offline` event, is `wentOffline`.
 * - `offline`: a check the probe passes is `cameOnline`.
 *
 * @param networkConnectionProbe The network's running probe.
 * @returns The running machine. Its owner ends it with `stop()`.
 */
export function createNetworkMachine(networkConnectionProbe: ConnectionProbeMachine): NetworkMachine {
    const machine = NetworkGraph.implement({
        probePassed: {
            $: () => firstCheckEnded$(networkConnectionProbe).pipe(filter(isNode('connected'))),
            next: ({ data }) => ({ checkedAt: data.checkedAt }),
        },
        probeFailed: {
            $: () => firstCheckEnded$(networkConnectionProbe).pipe(filter(isNode('disconnected'))),
            next: ({ data }) => ({ since: data.since }),
        },
        backgroundProbePassed: {
            $: () => checkEndedIn$(networkConnectionProbe, 'connected'),
            next: ({ data }) => ({ checkedAt: data.checkedAt }),
        },
        connectivityLost: {
            $: () =>
                merge(
                    checkEndedIn$(networkConnectionProbe, 'disconnected').pipe(map(({ data }) => data.since)),
                    browserEvent$('offline')
                ),
            next: (since: number) => ({ since }),
        },
        connectivityRestored: {
            $: () => checkEndedIn$(networkConnectionProbe, 'connected'),
            next: ({ data }) => ({ checkedAt: data.checkedAt }),
        },
    });

    return machine.close().start('checking');
}

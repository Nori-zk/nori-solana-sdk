import { filter, map, merge, Subject } from 'rxjs';
import { NetworkGraph } from './network.js';
import { checkEndedIn$, firstCheckEnded$ } from './probe/connectionProbeOutcomes.js';
import { type NetworkConnectionProbeMachine } from './probe/probes/network/networkProbe.impl.js';
import { browserEvent$ } from './probe/probes/network/testEndpointsProbe.impl.js';
import { isNode } from '@yaw-rx/ystate/selectors';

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
 * @returns The running machine. Its control:
 *   - `close()`: moves the machine to `closed`.
 */
export function createNetworkMachine(networkConnectionProbe: Pick<NetworkConnectionProbeMachine, 'event$' | 'state$'>) {
    const close$ = new Subject<void>();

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
        close: {
            $: () => close$,
            next: () => ({}),
        },
    });

    const network = machine.close().start('checking');
    return Object.assign(network, { close: () => close$.next() });
}

/** The running network machine, with `close()`. */
export type NetworkMachine = ReturnType<typeof createNetworkMachine>;

import { filter, map, merge, Subject, switchMap, take } from 'rxjs';
import { atNode } from '../../utils/machines.js';
import { NetworkGraph } from './network.js';
import { type NetworkConnectionProbeMachine } from './probe/probes/network/networkProbe.impl.js';
import { browserEvent$ } from './probe/probes/network/testEndpointsProbe.impl.js';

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
    const { event$, state$ } = networkConnectionProbe;

    // The probe's first check, whichever way it ended, read from its state, so one that ended before counts.
    const firstCheck$ = state$.pipe(
        filter((state) => state.node === 'connected' || state.node === 'disconnected'),
        take(1)
    );

    /**
     * Each check the probe ends in `node`, from now on, with what it carries.
     *
     * @param node `connected` or `disconnected`.
     * @returns The probe's state as each such check ends.
     */
    const checkEndedIn$ = <TNode extends 'connected' | 'disconnected'>(node: TNode) =>
        event$.pipe(
            filter(({ to }) => to === node),
            switchMap(() => state$.pipe(filter(atNode(node)), take(1)))
        );

    const machine = NetworkGraph.implement({
        probePassed: {
            $: () => firstCheck$.pipe(filter(atNode('connected'))),
            next: ({ data }) => ({ checkedAt: data.checkedAt }),
        },
        probeFailed: {
            $: () => firstCheck$.pipe(filter(atNode('disconnected'))),
            next: ({ data }) => ({ since: data.since }),
        },
        backgroundProbePassed: {
            $: () => checkEndedIn$('connected'),
            next: ({ data }) => ({ checkedAt: data.checkedAt }),
        },
        connectivityLost: {
            $: () =>
                merge(
                    checkEndedIn$('disconnected').pipe(map(({ data }) => data.since)),
                    browserEvent$('offline')
                ),
            next: (since: number) => ({ since }),
        },
        connectivityRestored: {
            $: () => checkEndedIn$('connected'),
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

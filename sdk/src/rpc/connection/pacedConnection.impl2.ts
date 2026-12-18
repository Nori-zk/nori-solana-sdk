import { type SourceNodeData, type StateUnion } from '@yaw-rx/ystate';
import { filter, type Observable, switchMap, take } from 'rxjs';
import { type ConnectionNodes } from './connection.impl2.js';
import { type pacedOf } from './pacedConnection2.js';
import { type ConnectionLoad, type GrantedRawClients } from './transport/http/grants2.js';
import { type ConnectionProbeMachine } from './probe/connectionProbe.impl2.js';
import { nextCheckEnded$, type ProbeCheckEnded } from './probe/connectionProbeOutcomes2.js';
import { isNode, nodeDataOnEntry$, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

/**
 * The nodes the transitions of a graph spreading `pacedOf` read: `ready`, which serves (`connectionOf`'s), and
 * `overwhelmed`, which serves at a limited rate (`pacedOf`'s). A host graph's own nodes extend them.
 */
export type PacedNodes = {
    ready: ConnectionNodes['ready'];
    overwhelmed: ReturnType<typeof pacedOf<ConnectionNodes['ready']>>['nodes']['overwhelmed'];
};

/**
 * The probe failing its next check after each entry into `overwhelmed`: the endpoint stopped answering while the
 * connection served it at the rate it takes. It is a failed read, which checks the connection again from
 * `connecting` (`recheckStartedWhileOverwhelmed`).
 *
 * @param probe The connection's probe.
 * @param state$ The connection machine's states.
 * @returns Each such failed check.
 */
export const probeFailedWhileOverwhelmed$ = <TNodes extends PacedNodes>(
    probe: ConnectionProbeMachine,
    state$: Observable<StateUnion<TNodes>>
): Observable<Extract<ProbeCheckEnded, { node: 'disconnected' }>> =>
    runOnceOnEntry$(state$, 'overwhelmed', () => nextCheckEnded$(probe)).pipe(filter(isNode('disconnected')));

/**
 * What the transitions of a graph spreading `pacedOf` react to.
 *
 * @template TNodes The host graph's nodes.
 * @template TRawClient The transport's raw client over the grants.
 * @template TAnswer What the transport's requests answer with.
 */
export interface PacedTransitionsOptions<TNodes extends PacedNodes, TRawClient, TAnswer> {
    /** The connection's raw clients over its grants, whose count and rate it follows. */
    granted: GrantedRawClients<TRawClient, TAnswer>;
    /** The machine's states, from `currentNode$`. */
    state$: Observable<StateUnion<TNodes>>;
}

/**
 * The transitions of a graph spreading `pacedOf`: the grants of the
 * endpoint the connection serves limiting the rate, changing the limit,
 * and lifting it. Each carries the serving node's data (what `ready`
 * carries) as it is. Spread into the graph's `implement` next to
 * `connectionTransitions`, whose failed read and going offline
 * serve `overwhelmed`'s edges too.
 *
 * @param options The grants, the machine's states, and which endpoint a node serves.
 * @returns The transitions, by name.
 */
export function pacedTransitions<TNodes extends PacedNodes, TRawClient, TAnswer>(options: PacedTransitionsOptions<TNodes, TRawClient, TAnswer>) {
    const { granted, state$ } = options;
    return {
        // The grants limit the rate once the endpoint turns requests away for too many.
        overwhelmed: {
            $: (): Observable<ConnectionLoad> =>
                nodeDataOnEntry$(state$, 'ready').pipe(
                    switchMap(() => granted.load$.pipe(filter(({ ratePerSecond }) => ratePerSecond !== Infinity)))
                ),
            next: ({ ratePerSecond }: ConnectionLoad, _dest: unknown, source: SourceNodeData<TNodes, 'ready'>) => ({
                ...source,
                ratePerSecond,
            }),
        },
        // Each new limit, against the one the node holds, so entering it again does not fire it again.
        rateChanged: {
            $: (): Observable<number> =>
                nodeDataOnEntry$(state$, 'overwhelmed').pipe(
                    switchMap((data) =>
                        granted.rate$.pipe(
                            filter((rate) => rate !== Infinity && rate !== data.ratePerSecond),
                            take(1)
                        )
                    )
                ),
            next: (ratePerSecond: number, _dest: unknown, source: SourceNodeData<TNodes, 'overwhelmed'>) => ({ ...source, ratePerSecond }),
        },
        relieved: {
            $: (): Observable<ConnectionLoad> =>
                nodeDataOnEntry$(state$, 'overwhelmed').pipe(
                    switchMap(() => granted.load$.pipe(filter(({ ratePerSecond }) => ratePerSecond === Infinity)))
                ),
            next: (_load: ConnectionLoad, _dest: unknown, { ratePerSecond: _limit, ...serving }: SourceNodeData<TNodes, 'overwhelmed'>) =>
                serving,
        },
    };
}

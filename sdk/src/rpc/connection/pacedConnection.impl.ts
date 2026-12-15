import { type ResolveNodeData, type SourceNodeData, type StateUnion } from '@yaw-rx/ystate';
import { filter, type Observable, switchMap, take } from 'rxjs';
import { type ConnectionNodes } from './connection.impl.js';
import { type pacedOf } from './pacedConnection.js';
import { type ConnectionLoad, type GrantedClients } from './transport/http/grants.js';
import { type ConnectionProbeMachine } from './probe/connectionProbe.impl.js';
import { nextCheckEnded$ } from './probe/connectionProbeOutcomes.js';
import { isNode, nodeDataOnEntry$, runOnceOnEntry$, type RunningNode } from '@yaw-rx/ystate/selectors';

/**
 * The probe failing its next check after each entry into `overwhelmed`: the endpoint stopped answering while the
 * connection served it at the rate it takes. It is a failed read, which checks the connection again from
 * `connecting` (`recheckStartedWhileOverwhelmed`).
 *
 * @param probe The connection's probe.
 * @param state$ The connection machine's states.
 * @returns Each such failed check.
 */
export const probeFailedWhileOverwhelmed$ = (
    probe: ConnectionProbeMachine,
    state$: Observable<RunningNode>
): Observable<unknown> =>
    runOnceOnEntry$(state$, 'overwhelmed', () => nextCheckEnded$(probe)).pipe(filter(isNode('disconnected')));

/** The nodes a graph spreading `pacedOf` serves in: `ready`, carrying `TServing`, and `overwhelmed`. */
type PacedNodes<TServing extends ConnectionNodes['ready']> = { ready: TServing } & ReturnType<
    typeof pacedOf<TServing>
>['nodes'];

/**
 * What the transitions of a graph spreading `pacedOf` react to.
 *
 * @template TServing What `ready` carries.
 * @template TClient The transport's client over the grants.
 * @template TAnswer What the transport's requests answer with.
 */
export interface PacedTransitionsOptions<TServing extends ConnectionNodes['ready'], TClient, TAnswer> {
    /** The connection's clients over its grants, whose count and rate it follows. */
    granted: GrantedClients<TClient, TAnswer>;
    /** The machine's states, from `currentNode$`. */
    state$: Observable<StateUnion<PacedNodes<TServing>> | RunningNode>;
    /** The endpoint a serving node serves, whose grants it follows (default: its `url`). */
    endpointOf?: (serving: ResolveNodeData<PacedNodes<TServing>, 'ready' | 'overwhelmed'>) => string;
}

/**
 * The transitions of a graph spreading `pacedOf`: the grants of the
 * endpoint the connection serves limiting the rate, changing the limit,
 * and lifting it. Each carries the serving node's data (`TServing`, what
 * `ready` carries) as it is. Spread into the graph's `implement` next to
 * `connectionTransitions`, whose failed read and going offline
 * serve `overwhelmed`'s edges too.
 *
 * @param options The grants, the machine's states, and which endpoint a node serves.
 * @returns The transitions, by name.
 */
export function pacedTransitions<TServing extends ConnectionNodes['ready'], TClient, TAnswer>(
    options: PacedTransitionsOptions<TServing, TClient, TAnswer>
) {
    const { granted, state$ } = options;
    type Nodes = PacedNodes<TServing>;
    const endpointOf = options.endpointOf ?? ((serving: ResolveNodeData<Nodes, 'ready' | 'overwhelmed'>) => serving.url);
    return {
        // The grants limit the rate once the endpoint turns requests away for too many.
        overwhelmed: {
            $: (): Observable<ConnectionLoad> =>
                nodeDataOnEntry$(state$, 'ready').pipe(
                    switchMap((data) =>
                        granted.loadOf(endpointOf(data)).pipe(filter(({ ratePerSecond }) => ratePerSecond !== Infinity))
                    )
                ),
            next: ({ ratePerSecond }: ConnectionLoad, _dest: unknown, source: SourceNodeData<Nodes, 'ready'>) => ({
                ...source,
                ratePerSecond,
            }),
        },
        // Each new limit, against the one the node holds, so entering it again does not fire it again.
        rateChanged: {
            $: (): Observable<number> =>
                nodeDataOnEntry$(state$, 'overwhelmed').pipe(
                    switchMap((data) =>
                        granted.rateOf(endpointOf(data)).pipe(
                            filter((rate) => rate !== Infinity && rate !== data.ratePerSecond),
                            take(1)
                        )
                    )
                ),
            next: (ratePerSecond: number, _dest: unknown, source: SourceNodeData<Nodes, 'overwhelmed'>) => ({ ...source, ratePerSecond }),
        },
        relieved: {
            $: (): Observable<ConnectionLoad> =>
                nodeDataOnEntry$(state$, 'overwhelmed').pipe(
                    switchMap((data) =>
                        granted.loadOf(endpointOf(data)).pipe(filter(({ ratePerSecond }) => ratePerSecond === Infinity))
                    )
                ),
            next: (_load: ConnectionLoad, _dest: unknown, { ratePerSecond: _limit, ...serving }: SourceNodeData<Nodes, 'overwhelmed'>) =>
                serving,
        },
    };
}

import { type NodeData, type SourceNodeData, type StateUnion } from '@yaw-rx/ystate';
import { filter, map, type Observable, type ObservedValueOf, switchMap } from 'rxjs';
import { type ConnectionNodes, type WrongNetworkCheck, type WrongNetworkData } from './connection.impl2.js';
import { chainChangesIn$, isChainFound, onOtherChain } from './chain/chain2.js';
import { type ConnectionProbeMachine } from './probe/connectionProbe.impl2.js';
import { nextCheckEnded$, type ProbeCheckEnded } from './probe/connectionProbeOutcomes2.js';
import { isNode, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

/** What the transitions of a graph spreading `connectionReadyOutcomesEdges` react to. */
export interface ConnectionReadyOutcomesTransitionsOptions<TNodes extends ConnectionNodes> extends WrongNetworkCheck {
    /** The connection's running probe, once it exists. */
    connectionProbe$: Observable<ConnectionProbeMachine>;
    /** The connection machine's states, from `currentNode$`. */
    state$: Observable<StateUnion<TNodes>>;
}

/** `connectionReadyOutcomesTransitions`'s options for a graph whose `wrongNetwork` carries more than what was found. */
export interface ConnectionReadyOutcomesTransitionsWithWrongNetworkDataOptions<TWrongNetwork extends NodeData, TNodes extends ConnectionNodes>
    extends ConnectionReadyOutcomesTransitionsOptions<TNodes>,
        WrongNetworkData<TWrongNetwork> {}

/**
 * The probe's next check after each entry into `ready`, from when it next
 * starts one, as it ends: one per entry, shared by its outcome edges. A
 * check that started before the connection was ready is never its
 * background check.
 *
 * @param connectionProbe$ The connection's running probe, once it exists.
 * @param state$ The connection machine's states.
 * @returns The state each such check ends in.
 */
export function probeCheckWhileReady$<TNodes extends ConnectionNodes>(
    connectionProbe$: Observable<ConnectionProbeMachine>,
    state$: Observable<StateUnion<TNodes>>
): Observable<ProbeCheckEnded> {
    return runOnceOnEntry$(state$, 'ready', () => connectionProbe$.pipe(switchMap(nextCheckEnded$)));
}

/**
 * The transitions of a graph spreading `connectionReadyOutcomesEdges`.
 *
 * - The probe's next check after each entry into `ready` passing is `stillReady`, and failing is `stoppedAnswering`,
 *   with why.
 * - The connection's chain changing to another chain while `ready` is `switchedToWrongNetwork`.
 *
 * `wrongNetwork` also carries what the graph's `wrongNetwork` carries besides (`wrongNetworkData`). Spread into the
 * graph's `implement`, next to `connectionTransitions`.
 *
 * @param options The connection's probe, its chain, its states, and what `wrongNetwork` carries besides.
 * @returns The transitions, by name.
 */
export function connectionReadyOutcomesTransitions<TWrongNetwork extends NodeData, TNodes extends ConnectionNodes>(
    options:
        | ConnectionReadyOutcomesTransitionsOptions<TNodes>
        | ConnectionReadyOutcomesTransitionsWithWrongNetworkDataOptions<TWrongNetwork, TNodes>
) {
    const { expectedChain } = options;
    const wrongNetworkData = 'wrongNetworkData' in options ? options.wrongNetworkData : undefined;
    const probeCheck$ = probeCheckWhileReady$(options.connectionProbe$, options.state$);
    const otherNetworkFound$ = chainChangesIn$(options.state$, 'ready', options.chain$).pipe(
        filter(isChainFound),
        filter((on) => onOtherChain(on, expectedChain)),
        map((on) => ({ uri: on.uri, found: on.chain, expected: expectedChain }))
    );
    return {
        backgroundCheckPassed: {
            $: () =>
                probeCheck$.pipe(filter(isNode('connected'))),
            next: (
                { data }: Extract<ProbeCheckEnded, { node: 'connected' }>,
                _dest: unknown,
                source: SourceNodeData<TNodes, 'ready'>
            ) => ({ uri: source.uri, checkedAt: data.checkedAt }),
        },
        backgroundCheckFoundOtherNetwork: {
            $: () => otherNetworkFound$,
            next: ({ uri, found, expected }: ObservedValueOf<typeof otherNetworkFound$>) => ({
                ...wrongNetworkData,
                uri,
                found,
                expected,
                failedChecks: 1,
            }),
        },
        backgroundCheckFailed: {
            $: () =>
                probeCheck$.pipe(filter(isNode('disconnected'))),
            next: (
                { data }: Extract<ProbeCheckEnded, { node: 'disconnected' }>,
                _dest: unknown,
                source: SourceNodeData<TNodes, 'ready'>
            ) => ({ uri: source.uri, failedChecks: 1, error: data.reason }),
        },
    };
}

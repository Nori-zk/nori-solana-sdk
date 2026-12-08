import { filter, map, type Observable, switchMap } from 'rxjs';
import { type GraphState } from '../../utils/machines.js';
import { chainChangesIn$, type ConnectionChain, onOtherChain } from './chain/chain.js';
import { type ConnectionProbeMachine } from './probe/connectionProbe.impl.js';
import { nextCheckEnded$, type ProbeCheckEnded } from './probe/connectionProbeOutcomes.js';
import { runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

/** What the transitions of a graph spreading `connectionReadyOutcomesEdges` react to. */
export interface ConnectionReadyOutcomesTransitionsOptions<TCarried extends object, TWrongNetwork extends object = object> {
    /** The connection's running probe, once it exists. */
    connectionProbe$: Observable<Pick<ConnectionProbeMachine, 'state$'>>;
    /** The connection's chain. */
    chain$: ConnectionChain;
    /** The chain the connection should be on. */
    expectedChain: string;
    /** The connection machine's states, from `currentNode$`. */
    state$: Observable<GraphState>;
    /** The data every live node carries besides its own, from the node it leaves. */
    carry: (source: TCarried) => TCarried;
    /** What the graph's `wrongNetwork` carries besides what was found (the wallet's `lastSwitchError`). */
    wrongNetworkData?: TWrongNetwork;
}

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
export function probeCheckWhileReady$(
    connectionProbe$: Observable<Pick<ConnectionProbeMachine, 'state$'>>,
    state$: Observable<GraphState>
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
 * Each carries the data every live node carries (`carry`); `wrongNetwork` also what the graph's `wrongNetwork`
 * carries besides (`wrongNetworkData`). Spread into the graph's `implement`, next to `connectionTransitions`.
 *
 * @param options The connection's probe, its chain, its states, what every live node carries, and what
 *   `wrongNetwork` carries besides.
 * @returns The transitions, by name.
 */
export function connectionReadyOutcomesTransitions<TCarried extends object, TWrongNetwork extends object = object>(
    options: ConnectionReadyOutcomesTransitionsOptions<TCarried, TWrongNetwork>
) {
    const { carry, expectedChain, wrongNetworkData } = options;
    const probeCheck$ = probeCheckWhileReady$(options.connectionProbe$, options.state$);
    return {
        backgroundCheckPassed: {
            $: () =>
                probeCheck$.pipe(
                    filter((state): state is Extract<ProbeCheckEnded, { node: 'connected' }> => state.node === 'connected')
                ),
            next: (
                { data }: Extract<ProbeCheckEnded, { node: 'connected' }>,
                _dest: unknown,
                source: TCarried & { url: string }
            ) => ({ ...carry(source), url: source.url, checkedAt: data.checkedAt }),
        },
        backgroundCheckFoundOtherNetwork: {
            $: () =>
                chainChangesIn$(options.state$, 'ready', options.chain$).pipe(
                    filter((on) => onOtherChain(on, expectedChain)),
                    map((on) => ({ url: on.url, found: 'chain' in on ? on.chain : '', expected: expectedChain }))
                ),
            next: (
                { url, found, expected }: { url: string; found: string; expected: string },
                _dest: unknown,
                source: TCarried
            ) => ({ ...carry(source), ...(wrongNetworkData as TWrongNetwork), url, found, expected, failedChecks: 1 }),
        },
        backgroundCheckFailed: {
            $: () =>
                probeCheck$.pipe(
                    filter((state): state is Extract<ProbeCheckEnded, { node: 'disconnected' }> => state.node === 'disconnected')
                ),
            next: (
                { data }: Extract<ProbeCheckEnded, { node: 'disconnected' }>,
                _dest: unknown,
                source: TCarried & { url: string }
            ) => ({ ...carry(source), url: source.url, failedChecks: 1, error: data.reason }),
        },
    };
}

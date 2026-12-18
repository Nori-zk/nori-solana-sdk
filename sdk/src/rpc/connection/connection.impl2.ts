import { type NodeData, type NodeState, type SourceNodeData, type StateUnion } from '@yaw-rx/ystate';
import { catchError, EMPTY, filter, map, merge, type Observable, type ObservedValueOf, of, share, switchMap, take, timer } from 'rxjs';
import { messageOf } from '../../utils/messageOf.js';
import { type ChainOn, type ConnectionChain, currentChain$, isChainFound, onChain, onOtherChain } from './chain/chain2.js';
import { type connectionOf } from './connection2.js';
import { type ResolvedHealthCheckTimings, retryDelayMs } from './healthCheckTimings2.js';
import { checkFailedWith } from './probe/check2.js';
import { type ConnectionProbeMachine } from './probe/connectionProbe.impl2.js';
import { type NetworkGraph } from './network2.js';
import { nodeDataOnEntry$, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

/** The nodes of a graph built with `connectionOf`. */
export type ConnectionNodes = ReturnType<typeof connectionOf>['nodes'];

/**
 * A connection whose check finds which network the endpoint serves (`wrongNetworkOf`): its chain, and the chain it
 * should be on.
 */
export interface WrongNetworkCheck {
    /** The connection's chain. */
    chain$: ConnectionChain;
    /** The chain the connection should be on. */
    expectedChain: string;
}

/** What must happen before the probe is forced (the websocket's socket opening); its failing fails the attempt. */
export interface BeforeProbe<TBefore> {
    before$: (uri: string) => Observable<TBefore>;
}

/** What `connectingChecks` checks on each entry into `connecting`: the connection's states, its probe, and the endpoint. */
export interface ConnectingChecksOptions<TNodes extends ConnectionNodes> {
    state$: Observable<StateUnion<TNodes>>;
    probe$: Observable<ConnectionProbeMachine>;
    /** The endpoint an attempt checks, from `connecting`'s data. */
    uri$: (data: NodeState<TNodes, 'connecting'>['data']) => Observable<string>;
}

/** `connectingChecks`'s options for a connection whose check finds which network the endpoint serves. */
export interface ConnectingChecksWithWrongNetworkOptions<TNodes extends ConnectionNodes>
    extends ConnectingChecksOptions<TNodes>,
        WrongNetworkCheck {}

/** `connectingChecks`'s options for a connection with something that must happen before the probe is forced. */
export interface ConnectingChecksWithBeforeProbeOptions<TNodes extends ConnectionNodes, TBefore>
    extends ConnectingChecksOptions<TNodes>,
        BeforeProbe<TBefore> {}

/** `connectingChecks`'s options for a connection with both. */
export interface ConnectingChecksWithWrongNetworkAndBeforeProbeOptions<TNodes extends ConnectionNodes, TBefore>
    extends ConnectingChecksOptions<TNodes>,
        WrongNetworkCheck,
        BeforeProbe<TBefore> {}

/**
 * The two checks `connecting` makes on each entry, an attempt: its probe, forced, and, once that passes, its chain
 * check. A connection whose check does not find which network the endpoint serves has no chain check: it is on the
 * expected chain once its probe passes.
 *
 * @param options The connection's states, its probe and the endpoint an attempt checks, from `connecting`'s data;
 *   its chain and the chain it should be on, when its check finds which network the endpoint serves
 *   (`WrongNetworkCheck`); and what must happen before the probe is forced (the websocket's socket opening), whose
 *   failing fails the attempt as the probe failing would, when it has that (`BeforeProbe`).
 * @returns
 *   - `probeChecked$`: the probe's forced check, once per attempt.
 *   - `chainChecked$`: the chain of what the connection is on, or why it could not be asked, once the probe passed,
 *     with how many checks had failed in a row before; nothing for a connection with no chain check.
 */
export function connectingChecks<TNodes extends ConnectionNodes, TBefore>(
    options:
        | ConnectingChecksOptions<TNodes>
        | ConnectingChecksWithWrongNetworkOptions<TNodes>
        | ConnectingChecksWithBeforeProbeOptions<TNodes, TBefore>
        | ConnectingChecksWithWrongNetworkAndBeforeProbeOptions<TNodes, TBefore>
) {
    const probeChecked$ = runOnceOnEntry$(options.state$, 'connecting', (data) =>
        options.uri$(data).pipe(
            take(1),
            switchMap((uri) =>
                ('before$' in options ? options.before$(uri) : of(undefined)).pipe(
                    take(1),
                    switchMap(() => options.probe$.pipe(take(1))),
                    switchMap((probe) => probe.checkNow()),
                    catchError((error: unknown) => of(checkFailedWith({ reason: messageOf(error) }))),
                    map((outcome) => ({ ...outcome, uri, failedChecks: data.failedChecks }))
                )
            )
        )
    );
    const chainChecked$ = !('chain$' in options)
        ? EMPTY
        : probeChecked$.pipe(
              filter((checked) => !('reason' in checked)),
              switchMap(({ failedChecks }) => currentChain$(options.chain$).pipe(map((on) => ({ ...on, failedChecks })))),
              share()
          );
    return { probeChecked$, chainChecked$ };
}

/** The probe's forced check, once per attempt, as `connectingChecks` gives it. */
type ProbeChecked$ = ReturnType<typeof connectingChecks>['probeChecked$'];

/** What the graph's `wrongNetwork` carries besides what was found (the wallet's `lastSwitchError`). */
export interface WrongNetworkData<TWrongNetwork extends NodeData> {
    wrongNetworkData: TWrongNetwork;
}

/** What the transition of a graph spreading `wrongNetworkOf` reacts to. */
export interface WrongNetworkTransitionsOptions {
    /** The chain check `connecting` makes. */
    chainChecked$: Observable<ChainOn>;
    /** The chain the connection should be on. */
    expectedChain: string | undefined;
}

/** `wrongNetworkTransitions`'s options for a graph whose `wrongNetwork` carries more than what was found. */
export interface WrongNetworkTransitionsWithWrongNetworkDataOptions<TWrongNetwork extends NodeData>
    extends WrongNetworkTransitionsOptions,
        WrongNetworkData<TWrongNetwork> {}

/**
 * The transition of a graph spreading `wrongNetworkOf`: the chain check finding another network, carrying what it
 * found and what was expected, and what the graph's `wrongNetwork` carries besides (`wrongNetworkData`). A
 * connection with no expected chain never finds another network.
 *
 * @param options The chain check `connecting` makes, the chain the connection should be on, and what `wrongNetwork`
 *   carries besides (the wallet's `lastSwitchError`).
 * @returns The transitions, by name.
 */
export function wrongNetworkTransitions<TNodes extends ConnectionNodes, TWrongNetwork extends NodeData>(
    options: WrongNetworkTransitionsOptions | WrongNetworkTransitionsWithWrongNetworkDataOptions<TWrongNetwork>
) {
    const { chainChecked$, expectedChain } = options;
    const wrongNetworkData = 'wrongNetworkData' in options ? options.wrongNetworkData : undefined;
    const otherNetworkFound$ =
        expectedChain === undefined
            ? EMPTY
            : chainChecked$.pipe(
                  filter(isChainFound),
                  filter((on) => onOtherChain(on, expectedChain)),
                  map(({ uri, chain }) => ({ uri, found: chain, expected: expectedChain }))
              );
    return {
        // The connection is on a chain other than the expected one.
        checkFoundOtherNetwork: {
            $: () => otherNetworkFound$,
            next: (
                { uri, found, expected }: ObservedValueOf<typeof otherNetworkFound$>,
                _dest: unknown,
                source: SourceNodeData<TNodes, 'connecting'>
            ) => ({
                ...wrongNetworkData,
                uri,
                found,
                expected,
                failedChecks: source.failedChecks + 1,
            }),
        },
    };
}

/** What the transitions of a graph built with `connectionOf` react to. */
export interface ConnectionTransitionsOptions<TNodes extends ConnectionNodes, TReadFailed> {
    /** The probe's forced check, once per entry into `connecting`, with the endpoint it checked (`connectingChecks`). */
    probeChecked$: ProbeChecked$;
    /** The chain check, once the probe passed (`connectingChecks`). */
    chainChecked$: Observable<ChainOn>;
    /**
     * The chain the connection should be on. Left out for a connection with no wrong network check, which is on the
     * expected chain once its probe passes.
     */
    expectedChain: string | undefined;
    /** A read failed to reach it. */
    readFailed$: Observable<TReadFailed>;
    /** The network went offline. */
    networkWentOffline$: Observable<NodeState<typeof NetworkGraph.nodes, 'offline'>>;
    /** The network came back online. */
    networkCameOnline$: Observable<NodeState<typeof NetworkGraph.nodes, 'online'>>;
    /** The machine's states, from `currentNode$`. */
    state$: Observable<StateUnion<TNodes>>;
    /** How long `waitingToRetry` waits before connecting again. */
    timings: ResolvedHealthCheckTimings;
}

/**
 * The endpoint of each attempt that found the connection on the expected chain: its chain check finding the expected
 * chain or, for a connection with no wrong network check, its probe passing.
 *
 * @param probeChecked$ The probe's forced check, once per attempt.
 * @param chainChecked$ The chain check, once the probe passed.
 * @param expectedChain The chain the connection should be on, if it has a wrong network check.
 * @returns The endpoint, once per attempt that found it.
 */
export function foundExpectedNetwork$(probeChecked$: ProbeChecked$, chainChecked$: Observable<ChainOn>, expectedChain: string | undefined) {
    return expectedChain === undefined
        ? probeChecked$.pipe(
              filter((checked) => !('reason' in checked)),
              map(({ uri }) => ({ uri }))
          )
        : chainChecked$.pipe(
              filter(isChainFound),
              filter((on) => onChain(on, expectedChain)),
              map(({ uri }) => ({ uri }))
          );
}

/**
 * The transitions of a graph built with `connectionOf`: `connecting`'s outcomes from its probe and its chain check,
 * a failed read, the doubling wait in `waitingToRetry`, and going offline and back. Spread into the graph's
 * `implement`, next to its own transitions.
 *
 * - The probe failing, or the chain check unable to ask the chain, is `checkFailed`.
 * - The chain check finding the expected chain, or the probe passing with no wrong network check, is
 *   `checkFoundExpectedNetwork`.
 *
 * @param options The checks, the expected chain, the signals, the machine's states and the timings.
 * @returns The transitions, by name.
 */
export function connectionTransitions<TNodes extends ConnectionNodes, TReadFailed>(
    options: ConnectionTransitionsOptions<TNodes, TReadFailed>
) {
    const { probeChecked$, chainChecked$, expectedChain, timings } = options;
    const expectedNetworkFound$ = foundExpectedNetwork$(probeChecked$, chainChecked$, expectedChain);
    const checkFailed$ = merge(
        probeChecked$.pipe(
            filter((checked) => 'reason' in checked),
            map(({ uri, reason }) => ({ uri, error: reason }))
        ),
        chainChecked$.pipe(
            filter((on) => 'error' in on),
            map(({ uri, error }) => ({ uri, error }))
        )
    );
    return {
        checkFoundExpectedNetwork: {
            $: () => expectedNetworkFound$,
            next: ({ uri }: ObservedValueOf<typeof expectedNetworkFound$>) => ({ uri, checkedAt: Date.now() }),
        },
        checkFailed: {
            $: () => checkFailed$,
            next: (
                { uri, error }: ObservedValueOf<typeof checkFailed$>,
                _dest: unknown,
                source: SourceNodeData<TNodes, 'connecting'>
            ) => ({
                uri,
                failedChecks: source.failedChecks + 1,
                error,
            }),
        },
        readFailed: {
            $: () => options.readFailed$,
            next: () => ({ failedChecks: 0 }),
        },
        retryDue: {
            $: () =>
                nodeDataOnEntry$(options.state$, 'waitingToRetry').pipe(
                    switchMap((data) => timer(retryDelayMs(data.failedChecks, timings)))
                ),
            next: (_due: unknown, _dest: unknown, source: SourceNodeData<TNodes, 'waitingToRetry'>) => ({
                failedChecks: source.failedChecks,
            }),
        },
        networkWentOffline: {
            $: () => options.networkWentOffline$,
            next: () => ({}),
        },
        networkCameOnline: {
            $: () => options.networkCameOnline$,
            next: () => ({ failedChecks: 0 }),
        },
    };
}

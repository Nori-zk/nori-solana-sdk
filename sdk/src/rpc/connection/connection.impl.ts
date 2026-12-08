import { catchError, EMPTY, filter, map, merge, type Observable, of, share, switchMap, take, timer } from 'rxjs';
import { type GraphState } from '../../utils/machines.js';
import { messageOf } from '../../utils/messageOf.js';
import { type ChainOn, type ConnectionChain, currentChain$, onChain, onOtherChain } from './chain/chain.js';
import { type ResolvedHealthCheckTimings, retryDelayMs } from './healthCheckTimings.js';
import { checkFailedWith, type ProbeCheckOutcome } from './probe/check.js';
import { type ConnectionProbeMachine } from './probe/connectionProbe.impl.js';
import { nodeDataOnEntry$, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

/** A probe check that failed, with why. */
type FailedProbeCheck = Extract<ProbeCheckOutcome, { passed: false }>;

/** What one entry into `connecting` was: the endpoint it checks, and how many checks had failed in a row before it. */
type Attempt = { url: string; failedChecks: number };

/**
 * The two checks `connecting` makes on each entry, an attempt: its probe, forced, and, once that passes, its chain
 * check. A connection with no chain question (`chain$` or `expectedChain` left out) has no chain check: it is on the
 * expected chain once its probe passes.
 *
 * @param options The connection's states, its probe, its chain and the chain it should be on; the endpoint an
 *   attempt checks, from `connecting`'s data; and what must happen before the probe is forced (the websocket's
 *   socket opening), whose failing fails the attempt as the probe failing would.
 * @returns
 *   - `probeChecked$`: the probe's forced check, once per attempt.
 *   - `chainChecked$`: the chain of what the connection is on, or why it could not be asked, once the probe passed,
 *     with how many checks had failed in a row before; nothing for a connection with no chain question.
 */
export function connectingChecks(options: {
    state$: Observable<GraphState>;
    probe$: Observable<Pick<ConnectionProbeMachine, 'checkNow'>>;
    chain$?: ConnectionChain;
    expectedChain?: string;
    url$: (data: unknown) => Observable<string>;
    before$?: (url: string) => Observable<unknown>;
}) {
    const { chain$, expectedChain, before$ } = options;
    const probeChecked$: Observable<ProbeCheckOutcome & Attempt> = runOnceOnEntry$(options.state$, 'connecting', (data) =>
        options.url$(data).pipe(
            take(1),
            switchMap((url) =>
                (before$ === undefined ? of(undefined) : before$(url)).pipe(
                    take(1),
                    switchMap(() => options.probe$.pipe(take(1))),
                    switchMap((probe) => probe.checkNow()),
                    catchError((error: unknown) => of(checkFailedWith({ reason: messageOf(error) }))),
                    map((outcome) => ({ ...outcome, url, failedChecks: (data as { failedChecks?: number }).failedChecks ?? 0 }))
                )
            )
        )
    );
    const chainChecked$: Observable<ChainOn & { failedChecks: number }> =
        chain$ === undefined || expectedChain === undefined
            ? EMPTY
            : probeChecked$.pipe(
                  filter((checked) => !('reason' in checked)),
                  switchMap(({ failedChecks }) => currentChain$(chain$).pipe(map((on) => ({ ...on, failedChecks })))),
                  share()
              );
    return { probeChecked$, chainChecked$ };
}

/**
 * The transition of a graph spreading `wrongNetworkOf`: the chain check finding another network, carrying what it
 * found and what was expected, the data every live node carries (`carry`), and what the graph's `wrongNetwork`
 * carries besides (`wrongNetworkData`). A connection with no expected chain never finds another network.
 *
 * @param options The chain check `connecting` makes, the chain the connection should be on, what every live node
 *   carries, and what `wrongNetwork` carries besides (the wallet's `lastSwitchError`).
 * @returns The transitions, by name.
 */
export function wrongNetworkTransitions<TCarried extends object, TWrongNetwork extends object = object>(options: {
    chainChecked$: Observable<ChainOn>;
    expectedChain: string | undefined;
    carry: (source: TCarried) => TCarried;
    wrongNetworkData?: TWrongNetwork;
}) {
    const { chainChecked$, expectedChain, carry, wrongNetworkData } = options;
    return {
        // The connection is on a chain other than the expected one.
        checkFoundOtherNetwork: {
            $: () =>
                expectedChain === undefined
                    ? EMPTY
                    : chainChecked$.pipe(
                          filter((on) => onOtherChain(on, expectedChain)),
                          map(({ url, chain }) => ({ url, found: chain, expected: expectedChain }))
                      ),
            next: (
                { url, found, expected }: { url: string; found: string; expected: string },
                _dest: unknown,
                source: TCarried & { failedChecks: number }
            ) => ({
                ...carry(source),
                ...(wrongNetworkData as TWrongNetwork),
                url,
                found,
                expected,
                failedChecks: source.failedChecks + 1,
            }),
        },
    };
}

/** What the transitions of a graph built with `connectionOf` react to. */
export interface ConnectionTransitionsOptions<TCarried extends object> {
    /** The probe's forced check, once per entry into `connecting`, with the endpoint it checked (`connectingChecks`). */
    probeChecked$: Observable<ProbeCheckOutcome & { url: string }>;
    /** The chain check, once the probe passed (`connectingChecks`). */
    chainChecked$: Observable<ChainOn>;
    /**
     * The chain the connection should be on. Left out for a connection with no chain question, which is on the
     * expected chain once its probe passes.
     */
    expectedChain: string | undefined;
    /** A read failed to reach it. */
    readFailed$: Observable<unknown>;
    /** The network went offline. */
    networkWentOffline$: Observable<unknown>;
    /** The network came back online. */
    networkCameOnline$: Observable<unknown>;
    /** The owner is closing it. */
    close$: Observable<unknown>;
    /** The machine's states, from `currentNode$`. */
    state$: Observable<GraphState>;
    /** How long `waitingToRetry` waits before connecting again. */
    timings: ResolvedHealthCheckTimings;
    /** The data every live node carries besides its own, from the node it leaves. */
    carry: (source: TCarried) => TCarried;
}

/**
 * The endpoint of each attempt that found the connection on the expected chain: its chain check finding the expected
 * chain or, for a connection with no chain question, its probe passing.
 *
 * @param probeChecked$ The probe's forced check, once per attempt.
 * @param chainChecked$ The chain check, once the probe passed.
 * @param expectedChain The chain the connection should be on, if it has a chain question.
 * @returns The endpoint, once per attempt that found it.
 */
export function foundExpectedNetwork$(
    probeChecked$: Observable<ProbeCheckOutcome & { url: string }>,
    chainChecked$: Observable<ChainOn>,
    expectedChain: string | undefined
): Observable<{ url: string }> {
    return expectedChain === undefined
        ? probeChecked$.pipe(
              filter((checked) => !('reason' in checked)),
              map(({ url }) => ({ url }))
          )
        : chainChecked$.pipe(
              filter((on) => onChain(on, expectedChain)),
              map(({ url }) => ({ url }))
          );
}

/**
 * The transitions of a graph built with `connectionOf`: `connecting`'s outcomes from its probe and its chain check,
 * a failed read, the doubling wait in `waitingToRetry`, going offline and back, and closing; each carries the data
 * every live node carries (`carry`). Spread into the graph's `implement`, next to its own transitions.
 *
 * - The probe failing, or the chain check unable to ask the chain, is `checkFailed`.
 * - The chain check finding the expected chain, or the probe passing with no chain question, is
 *   `checkFoundExpectedNetwork`.
 *
 * @param options The checks, the expected chain, the signals, the machine's states and the timings.
 * @returns The transitions, by name.
 */
export function connectionTransitions<TCarried extends object>(options: ConnectionTransitionsOptions<TCarried>) {
    const { probeChecked$, chainChecked$, expectedChain, carry, timings } = options;
    type Source = TCarried & { failedChecks: number };
    return {
        checkFoundExpectedNetwork: {
            $: () => foundExpectedNetwork$(probeChecked$, chainChecked$, expectedChain),
            next: ({ url }: { url: string }, _dest: unknown, source: TCarried) => ({
                ...carry(source),
                url,
                checkedAt: Date.now(),
            }),
        },
        checkFailed: {
            $: () =>
                merge(
                    probeChecked$.pipe(
                        filter((checked): checked is FailedProbeCheck & { url: string } => 'reason' in checked),
                        map(({ url, reason }) => ({ url, error: reason }))
                    ),
                    chainChecked$.pipe(
                        filter((on): on is { url: string; error: string } => 'error' in on),
                        map(({ url, error }) => ({ url, error }))
                    )
                ),
            next: ({ url, error }: { url: string; error: string }, _dest: unknown, source: Source) => ({
                ...carry(source),
                url,
                failedChecks: source.failedChecks + 1,
                error,
            }),
        },
        readFailed: {
            $: () => options.readFailed$,
            next: (_failed: unknown, _dest: unknown, source: TCarried) => ({ ...carry(source), failedChecks: 0 }),
        },
        retryDue: {
            $: () =>
                nodeDataOnEntry$(options.state$, 'waitingToRetry').pipe(
                    switchMap((data) => timer(retryDelayMs((data as { failedChecks: number }).failedChecks, timings)))
                ),
            next: (_due: unknown, _dest: unknown, source: Source) => ({
                ...carry(source),
                failedChecks: source.failedChecks,
            }),
        },
        networkWentOffline: {
            $: () => options.networkWentOffline$,
            next: (_offline: unknown, _dest: unknown, source: TCarried) => ({ ...carry(source) }),
        },
        networkCameOnline: {
            $: () => options.networkCameOnline$,
            next: (_online: unknown, _dest: unknown, source: TCarried) => ({ ...carry(source), failedChecks: 0 }),
        },
        close: {
            $: () => options.close$,
            next: () => ({}),
        },
    };
}

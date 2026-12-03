import {
    asapScheduler,
    catchError,
    defer,
    EMPTY,
    filter,
    first,
    fromEvent,
    map,
    merge,
    type Observable,
    observeOn,
    of,
    ReplaySubject,
    switchMap,
    take,
    timer,
} from 'rxjs';
import { dataOnEntry$, requestOnEntry$, stateOf$, type StartedMachine } from '../../utils/machines.js';
import { type TransportFailure } from './connectionCheck.js';
import { ConnectionProbeGraph, type ConnectionProbeState } from './connectionProbe.js';

/** Endpoints probed for connectivity when the app gives none: any one answering means online. */
export const DEFAULT_CONNECTIVITY_PROBE_URLS = [
    'https://www.google.com/generate_204',
    'https://1.1.1.1/cdn-cgi/trace',
    'https://www.cloudflare.com/cdn-cgi/trace',
];

export interface NetworkOptions {
    /** Endpoints to probe; any one answering means online (default: `DEFAULT_CONNECTIVITY_PROBE_URLS`). */
    probeUrls?: string[];
    /** Delay between probes, online or offline, in ms (default: 15000). */
    probeIntervalMs?: number;
    /** Time a probe may take before it counts as failed, in ms (default: 5000). */
    probeTimeoutMs?: number;
}

/** What one connectivity probe found, and when. */
export interface Probe {
    answered: boolean;
    at: number;
}

/**
 * Whether any of `urls` answers within `timeoutMs`. Any response counts,
 * whatever its status: only a request that never gets one means offline.
 * `no-cors` lets a browser reach endpoints of another origin, where the
 * response is opaque but still a response.
 *
 * @param urls The endpoints to try.
 * @param timeoutMs How long each may take.
 * @returns Whether one answered, and when the probe finished, once.
 */
function probe$(urls: string[], timeoutMs: number): Observable<Probe> {
    return merge(
        ...urls.map((url) =>
            defer(() =>
                fetch(url, {
                    method: 'GET',
                    mode: 'no-cors',
                    cache: 'no-store',
                    signal: AbortSignal.timeout(timeoutMs),
                })
            ).pipe(
                map(() => true),
                catchError(() => of(false))
            )
        )
    ).pipe(
        first((answered) => answered, false),
        map((answered) => ({ answered, at: Date.now() }))
    );
}

/**
 * The browser's `online` or `offline` events, with when each arrived. In a
 * browser the global object is the window, an `EventTarget`; in Node it is
 * not, and there are no such events.
 *
 * @param type `online` or `offline`.
 * @returns The time of each event, in ms since the epoch.
 */
export function browserEvent$(type: 'online' | 'offline'): Observable<number> {
    const target: unknown = globalThis;
    if (typeof EventTarget === 'undefined' || !(target instanceof EventTarget))
        return EMPTY;
    return fromEvent(target, type).pipe(map(() => Date.now()));
}

/**
 * Starts the fallback loop's probe (`ConnectionProbeGraph`): whether the
 * device reaches the internet, from the test endpoints the app configures.
 * It has no channel of its own, so every check is the test: a request to the
 * test endpoints, where any one answering passes. Browser events are not
 * trusted alone, because a browser reports being online on a network with no
 * internet: `online` only makes a check due at once, and `offline` fails a
 * check at once. In a browser the endpoints should be a file the app hosts
 * on its own origin, because cross-site requests to third parties get
 * blocked; in Node, absolute URLs.
 *
 * - The first check starts at once.
 * - A check falls due again `probeIntervalMs` after the last one ended, or
 *   at once on the browser's `online` event.
 * - While `connected`, the browser's `offline` event starts a check at
 *   once, and the check fails with it.
 *
 * @param options The endpoints to probe, how often, and how long each probe may take.
 * @returns The running probe. Its owner ends it with `stop()`.
 */
export function createTestEndpointsConnectionProbeMachine({
    probeUrls = DEFAULT_CONNECTIVITY_PROBE_URLS,
    probeIntervalMs = 15_000,
    probeTimeoutMs = 5000,
}: NetworkOptions = {}) {
    const started$ = new ReplaySubject<StartedMachine<ConnectionProbeState>>(1);
    const state$ = stateOf$(started$);

    // One probe per entry into `checking`, shared by its outcome edges. A check the browser going offline started
    // fails on the next tick, so that `checking` shows on `state$`.
    const probed$ = requestOnEntry$(state$, 'checking', ({ transportFailure }) =>
        transportFailure === undefined
            ? probe$(probeUrls, probeTimeoutMs)
            : of<Probe>({ answered: false, at: Date.now() }).pipe(observeOn(asapScheduler))
    );

    /**
     * The next check, on entry into `node`: one interval later, or at once when the browser comes back online.
     *
     * @param node `connected` or `disconnected`.
     * @returns One emission, when the next check is due.
     */
    const nextCheckDueFrom$ = (node: 'connected' | 'disconnected') =>
        dataOnEntry$(state$, node).pipe(switchMap(() => merge(timer(probeIntervalMs), browserEvent$('online')).pipe(take(1))));

    const machine = ConnectionProbeGraph.implement({
        checkDue: {
            $: () =>
                merge(
                    merge(dataOnEntry$(state$, 'unknown'), nextCheckDueFrom$('connected'), nextCheckDueFrom$('disconnected')).pipe(
                        map((): TransportFailure | undefined => undefined)
                    ),
                    dataOnEntry$(state$, 'connected').pipe(
                        switchMap(() => browserEvent$('offline')),
                        map((): TransportFailure | undefined => ({ reason: 'The browser went offline.' }))
                    )
                ),
            next: (transportFailure: TransportFailure | undefined) => ({ startedAt: Date.now(), transportFailure }),
        },
        checkPassed: {
            $: () => probed$.pipe(filter(({ answered }) => answered)),
            next: ({ at }: Probe) => ({ checkedAt: at }),
        },
        checkFailed: {
            $: () => probed$.pipe(filter(({ answered }) => !answered)),
            next: ({ at }: Probe) => ({ since: at, reason: `None of ${probeUrls.join(', ')} answered.`, code: undefined }),
        },
    });

    const running = machine.close().start('unknown');
    started$.next(running);
    return running;
}

/** The fallback loop's running probe. */
export type TestEndpointsConnectionProbeMachine = ReturnType<typeof createTestEndpointsConnectionProbeMachine>;

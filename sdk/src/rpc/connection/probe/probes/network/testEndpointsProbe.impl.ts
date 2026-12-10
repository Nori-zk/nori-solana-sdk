import { catchError, defer, EMPTY, first, fromEvent, map, merge, type Observable, of, switchMap, take, timer } from 'rxjs';
import { checkFailedWith, type ProbeCheck, type ProbeCheckOutcome, transportFailureCheck } from '../../check.js';
import { startProbeMachine } from '../../connectionProbe.impl.js';

/**
 * Endpoints probed for connectivity outside a browser when the app gives none: any one answering means online. A
 * browser probes the page's own origin instead (`defaultProbeUrls`).
 */
export const DEFAULT_CONNECTIVITY_PROBE_URLS = [
    'https://www.google.com/generate_204',
    'https://1.1.1.1/cdn-cgi/trace',
    'https://www.cloudflare.com/cdn-cgi/trace',
];

/**
 * The endpoints probed when the app gives none: in a browser, the page's own origin, which ad blockers and the
 * page's own network rules never block, as they may block a third party's; outside one, the well-known endpoints
 * (`DEFAULT_CONNECTIVITY_PROBE_URLS`).
 *
 * @returns The endpoints.
 */
export const defaultProbeUrls = (): string[] =>
    typeof location !== 'undefined' && /^https?:$/.test(location.protocol)
        ? [`${location.origin}/`]
        : DEFAULT_CONNECTIVITY_PROBE_URLS;

/**
 * Whether the browser says the device has no network at all (`navigator.onLine` false), which it is right about;
 * its saying it has one is not trusted, as a network may have no internet. Outside a browser, never.
 *
 * @returns `true` while the browser says it is offline.
 */
const browserSaysOffline = (): boolean => typeof navigator !== 'undefined' && navigator.onLine === false;

export interface NetworkOptions {
    /** Endpoints to probe; any one answering means online (default: `defaultProbeUrls()`, the page's own origin in a browser). */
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
 * check at once, as does a check while `navigator.onLine` is false, without a
 * request. In a browser the endpoints default to the page's own origin,
 * because cross-site requests to third parties get blocked; in Node, to
 * well-known absolute URLs. Its checks run from a queue, as every probe's do
 * (`startProbeMachine`).
 *
 * - The first check is due at once.
 * - A check falls due again `probeIntervalMs` after the last one ended, or
 *   at once on the browser's `online` event.
 * - While `connected`, the browser's `offline` event queues a check that
 *   fails with it.
 * - The check `checkNow()` forces is the test, sent when the check starts.
 *
 * @param options The endpoints to probe, how often, and how long each probe may take.
 * @returns The running probe, with `checkNow()`. Its owner ends it with `stop()`.
 */
export function createTestEndpointsConnectionProbeMachine({
    probeUrls = defaultProbeUrls(),
    probeIntervalMs = 15_000,
    probeTimeoutMs = 5000,
}: NetworkOptions = {}) {
    const testCheck = (): ProbeCheck => ({
        transportFailure: undefined,
        check$: () =>
            defer(() =>
                browserSaysOffline()
                    ? of(checkFailedWith({ reason: 'The browser says it is offline.' }))
                    : probe$(probeUrls, probeTimeoutMs).pipe(
                          map(({ answered, at }): ProbeCheckOutcome =>
                              answered
                                  ? { passed: true, at }
                                  : { passed: false, at, reason: `None of ${probeUrls.join(', ')} answered.`, code: undefined }
                          )
                      )
            ),
    });
    return startProbeMachine({
        scheduled$: (state$) =>
            state$.pipe(
                switchMap((state) => {
                    if (state.node === 'checking') return EMPTY;
                    if (state.node === 'unknown') return of(testCheck());
                    const due$ = merge(timer(probeIntervalMs), browserEvent$('online')).pipe(take(1), map(testCheck));
                    if (state.node !== 'connected') return due$;
                    const wentOffline$ = browserEvent$('offline').pipe(map(() => transportFailureCheck({ reason: 'The browser went offline.' })));
                    return merge(due$, wentOffline$).pipe(take(1));
                })
            ),
        forced: testCheck,
    });
}

/** The fallback loop's running probe. */
export type TestEndpointsConnectionProbeMachine = ReturnType<typeof createTestEndpointsConnectionProbeMachine>;

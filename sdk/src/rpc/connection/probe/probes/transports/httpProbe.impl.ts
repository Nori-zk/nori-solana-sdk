import { type RunningNode } from '@yaw-rx/ystate/selectors';
import { distinctUntilChanged, map, type Observable, shareReplay, switchMap, take } from 'rxjs';
import { type ConnectionProbeMachine, createConnectionProbeMachine } from '../../connectionProbe.impl.js';
import { type TransportFailure } from '../../check.js';

/**
 * What an http connection's probe is made from.
 *
 * @template TReceived What a request to the URL comes back with.
 * @template TAnswer What the test query answers with.
 */
export interface HttpConnectionProbeSources<TReceived, TAnswer> {
    /** The endpoint's URLs, in the order the connection tries them. */
    urls: string[];
    /** The connection machine's states, from which the URL it is on is read. */
    connection$: Observable<RunningNode>;
    /** What the requests to one URL say of it, as they come back: those that reached it, and those that did not. */
    evidenceOf: (url: string) => { received$: Observable<TReceived>; transportFailures$: Observable<TransportFailure> };
    /**
     * One URL asked through the grants for its chain, given `timeoutMs`: its answer once, or an error when it fails or
     * goes unanswered for `timeoutMs` from when the grants send it (the wait for its turn is not counted).
     */
    testQuery: (url: string, timeoutMs: number) => Observable<TAnswer>;
    /** How long a check waits for evidence before it sends the test query, in ms. */
    intervalMs: number;
    /** How long a request of the test query may go unanswered once sent, in ms. */
    timeoutMs: number;
}

/**
 * The URL an http connection is on: the one it serves or was last checked
 * on, or the one its next check goes to (chosen, as the connection chooses
 * it, by how many checks failed in a row).
 *
 * @param state A state of the connection machine.
 * @param urls The endpoint's URLs.
 * @returns The URL.
 */
export const urlOf = ({ data }: RunningNode, urls: string[]): string => {
    const { url, failedChecks } = data;
    if (typeof url === 'string') return url;
    return urls[(typeof failedChecks === 'number' ? failedChecks : 0) % urls.length];
};

/**
 * Starts an http connection's probe (`ConnectionProbeGraph`), used for
 * Ethereum's http and Solana's: its checks of the URL the connection is on,
 * made from every request sent there through the grants. A request that
 * reached the endpoint, an error answer included, passes a check; one that
 * got no answer fails it. With no request for a check interval, the test
 * query goes: the URL asked for its chain, through the grants like every
 * request, so it is counted and waits its turn. Only its being answered
 * counts.
 *
 * @param sources The URLs, the connection's states, the evidence per URL, the test query and the timings.
 * @returns The running probe. Its owner ends it with `stop()`.
 */
export function createHttpConnectionProbeMachine<TReceived, TAnswer>(
    sources: HttpConnectionProbeSources<TReceived, TAnswer>
): ConnectionProbeMachine {
    const url$ = sources.connection$.pipe(
        map((state) => urlOf(state, sources.urls)),
        distinctUntilChanged(),
        shareReplay({ bufferSize: 1, refCount: false })
    );
    return createConnectionProbeMachine({
        received$: url$.pipe(switchMap((url) => sources.evidenceOf(url).received$)),
        transportFailures$: url$.pipe(switchMap((url) => sources.evidenceOf(url).transportFailures$)),
        testQuery: (timeoutMs) =>
            url$.pipe(
                take(1),
                switchMap((url) => sources.testQuery(url, timeoutMs))
            ),
        intervalMs: sources.intervalMs,
        timeoutMs: sources.timeoutMs,
    });
}

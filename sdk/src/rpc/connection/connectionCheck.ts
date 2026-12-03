import { catchError, defer, map, type Observable, of, race, switchMap, take, timeout, timer } from 'rxjs';
import { messageOf } from '../../utils/messageOf.js';
import { type ChannelClose } from './channel.js';

/**
 * How one check of a connection ended. It passed by evidence when something
 * came in on the connection, and by its test query when the test query
 * answered, with that answer. It failed when the transport failed, or when
 * the test query got no answer in time or failed, with the reason and, when
 * the transport gave one, the code. `at` is when it ended.
 */
export type ConnectionCheckOutcome<TAnswer> =
    | { outcome: 'passedByEvidence'; at: number }
    | { outcome: 'passedByTestQuery'; at: number; answer: TAnswer }
    | { outcome: 'failed'; at: number; reason: string; code: number | undefined };

/**
 * The transport failing, with why and the code it gave, if any: a socket the
 * endpoint closed or that was lost, an http request that could not reach the
 * endpoint, a wallet disconnecting.
 */
export type TransportFailure = { reason: string; code?: number };

/**
 * What a connection's checks are made from.
 *
 * @template TAnswer What the test query answers with.
 */
export interface ConnectionCheckSources<TAnswer> {
    /** Anything that comes in on the connection: replies, pushes, events. It shows the connection is working. */
    received$: Observable<unknown>;
    /** Each time the transport fails. It shows the connection has failed. */
    transportFailures$: Observable<TransportFailure>;
    /** The connection's test query: its answer once, or an error when it fails. */
    testQuery: () => Observable<TAnswer>;
    /** How long a check waits for something to come in before it sends the test query, in ms. */
    intervalMs: number;
    /** How long the test query may take to answer, in ms. */
    timeoutMs: number;
}

/**
 * The outcome of a check that failed, now.
 *
 * @param failure Why it failed, and the code the transport gave, if any.
 * @returns The outcome.
 */
export const checkFailedWith = ({ reason, code }: TransportFailure): ConnectionCheckOutcome<never> => ({
    outcome: 'failed',
    at: Date.now(),
    reason,
    code,
});

/**
 * The transport failure a channel's close is: the endpoint closing it, or
 * its being lost. A close we made ourselves is not a failure.
 *
 * @param close How the channel closed.
 * @returns The failure, or `undefined` when we closed it.
 */
export const transportFailureOfClose = (close: ChannelClose): TransportFailure | undefined =>
    close.closed === 'byEndpoint'
        ? { reason: close.reason, code: close.code }
        : close.closed === 'lostWithoutCloseFrame'
          ? { reason: 'The connection was lost with no close frame.' }
          : undefined;

/**
 * Something coming in passes the check.
 *
 * @param sources The connection's check sources.
 * @returns The outcome, once.
 */
const somethingReceivedPassesCheck = <TAnswer>({
    received$,
}: ConnectionCheckSources<TAnswer>): Observable<ConnectionCheckOutcome<TAnswer>> =>
    received$.pipe(
        take(1),
        map((): ConnectionCheckOutcome<TAnswer> => ({ outcome: 'passedByEvidence', at: Date.now() }))
    );

/**
 * The transport failing fails the check, with its reason and code.
 *
 * @param sources The connection's check sources.
 * @returns The outcome, once.
 */
const transportFailureFailsCheck = <TAnswer>({
    transportFailures$,
}: ConnectionCheckSources<TAnswer>): Observable<ConnectionCheckOutcome<TAnswer>> =>
    transportFailures$.pipe(take(1), map(checkFailedWith));

/**
 * The test query, sent now, settles the check: its answer passes it, and its
 * erroring or getting no answer within `timeoutMs` fails it.
 *
 * @param sources The connection's check sources.
 * @returns The outcome, once.
 */
const testQuerySettlesCheck = <TAnswer>({
    testQuery,
    timeoutMs,
}: ConnectionCheckSources<TAnswer>): Observable<ConnectionCheckOutcome<TAnswer>> =>
    defer(testQuery).pipe(
        timeout(timeoutMs),
        take(1),
        map((answer): ConnectionCheckOutcome<TAnswer> => ({ outcome: 'passedByTestQuery', at: Date.now(), answer })),
        catchError((error: unknown) => of(checkFailedWith({ reason: messageOf(error) })))
    );

/**
 * One check of a connection: something coming in passes it, and the
 * transport failing fails it, whichever happens first. With nothing coming
 * in for `intervalMs`, the test query is sent, and it settles the check
 * unless something else does first.
 *
 * @param sources What the connection's checks are made from.
 * @returns The outcome, once.
 */
export const connectionCheck$ = <TAnswer>(sources: ConnectionCheckSources<TAnswer>): Observable<ConnectionCheckOutcome<TAnswer>> =>
    race(
        somethingReceivedPassesCheck(sources),
        transportFailureFailsCheck(sources),
        timer(sources.intervalMs).pipe(switchMap(() => race(somethingReceivedPassesCheck(sources), testQuerySettlesCheck(sources))))
    );

import { catchError, defer, map, type Observable, of, race, take } from 'rxjs';
import { messageOf } from '../../../utils/messageOf.js';
import { type ChannelClose } from '../transport/websocket/channel2.js';

/** A check that passed. `at` is when it ended. */
export interface ProbeCheckPassed {
    passed: true;
    at: number;
}

/** A check that failed, with the reason and, when the transport gave one, the code. `at` is when it ended. */
export interface ProbeCheckFailed {
    passed: false;
    at: number;
    reason: string;
    code: number | undefined;
}

/**
 * How one check of a probe ended: passed, or failed with the reason and,
 * when the transport gave one, the code. `at` is when it ended.
 */
export type ProbeCheckOutcome = ProbeCheckPassed | ProbeCheckFailed;

/**
 * The transport failing, with why and the code it gave, if any: a socket the
 * endpoint closed or that was lost, an http request that could not reach the
 * endpoint, a wallet disconnecting.
 */
export interface TransportFailure {
    reason: string;
    code?: number;
}

/**
 * What a connection's checks are made from.
 *
 * @template TReceived What comes in on the connection.
 * @template TAnswer What the test query answers with.
 */
export interface ConnectionCheckSources<TReceived, TAnswer> {
    /** Anything that comes in on the connection: replies, pushes, events. It shows the connection is working. */
    received$: Observable<TReceived>;
    /** Each time the transport fails. It shows the connection has failed. */
    transportFailures$: Observable<TransportFailure>;
    /**
     * The connection's test query, given `timeoutMs`: its answer once, or an error when it fails or goes unanswered
     * for `timeoutMs` from when it is sent. The transport starts that time when it sends, so a wait for a turn in the
     * grants before it is sent never counts: an endpoint that slows us down is still answering.
     */
    testQuery: (timeoutMs: number) => Observable<TAnswer>;
    /**
     * How long after a check starts the next one falls due, in ms. Something coming in on the connection in between
     * passes it; otherwise it sends the test query.
     */
    intervalMs: number;
    /** How long the test query may go unanswered once sent, in ms. */
    timeoutMs: number;
}

/**
 * The outcome of a check that passed, now.
 *
 * @returns The outcome.
 */
export const checkPassedNow = (): ProbeCheckOutcome => ({ passed: true, at: Date.now() });

/**
 * The outcome of a check that failed, now.
 *
 * @param failure Why it failed, and the code the transport gave, if any.
 * @returns The outcome.
 */
export const checkFailedWith = ({ reason, code }: TransportFailure): ProbeCheckOutcome => ({
    passed: false,
    at: Date.now(),
    reason,
    code,
});

/**
 * A check for a probe's queue: the transport failure that started it, if
 * one did, and the check itself, which emits how it ended once.
 */
export interface ProbeCheck {
    transportFailure: TransportFailure | undefined;
    check$: () => Observable<ProbeCheckOutcome>;
}

/**
 * A check that fails at once with the transport failure that started it.
 *
 * @param failure The transport failure.
 * @returns The check.
 */
export const transportFailureCheck = (failure: TransportFailure): ProbeCheck => ({
    transportFailure: failure,
    check$: () => of(checkFailedWith(failure)),
});

/**
 * The transport failure a channel's close is: the endpoint closing it, or
 * its being lost. A close we made ourselves is not a failure.
 *
 * @param close How the channel closed.
 * @returns The failure, or `undefined` when we closed it.
 */
export const closeTransportFailure = (close: ChannelClose): TransportFailure | undefined =>
    close.closed === 'byEndpoint'
        ? { reason: close.reason, code: close.code }
        : close.closed === 'lostWithoutCloseFrame'
          ? { reason: 'The connection was lost with no close frame.' }
          : undefined;

/**
 * A check by the test query, asked now: its answer passes the check, and its
 * erroring, as it does when it goes unanswered for `timeoutMs` from when it is
 * sent, fails it. The transport failing first fails it, with its reason and
 * code.
 *
 * @param sources The connection's check sources.
 * @returns The outcome, once.
 */
export const testQueryCheck$ = <TReceived, TAnswer>({
    testQuery,
    timeoutMs,
    transportFailures$,
}: ConnectionCheckSources<TReceived, TAnswer>): Observable<ProbeCheckOutcome> =>
    race(
        transportFailures$.pipe(take(1), map(checkFailedWith)),
        defer(() => testQuery(timeoutMs)).pipe(
            take(1),
            map((): ProbeCheckOutcome => ({ passed: true, at: Date.now() })),
            catchError((error: unknown) => of(checkFailedWith({ reason: messageOf(error) })))
        )
    );

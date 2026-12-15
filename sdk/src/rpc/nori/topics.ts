import { catchError, EMPTY, filter, map, type Observable, share, shareReplay, switchMap, throwError } from 'rxjs';
import { type PushDecode, SeatPoolReleasedError } from '../connection/transport/websocket/seatPool.js';
import {
    decodeBridgeStateUpdate,
    decodeEthStateUpdate,
    decodeSystemNotice,
    decodeTransitionNotice,
    decodeTransitionTiming,
} from './noriMessages.js';
import { type NoriTopic, type NoriWebsocket } from './noriWebsocket.js';

/**
 * Returns an observable emitting one topic's messages, as `decodeMessage`
 * reads them. The topic goes through the seat pool of the URL Nori's
 * websocket connects to, asked for by the websocket's own connection
 * machine, which owns the topics the connections share: the pool subscribes
 * it on the server on every socket that comes to serve while anyone listens,
 * and unsubscribes it when the last listener stops. Nori's websocket is the
 * only way to its topics, so each asks for an `only` seat. When the
 * websocket moves to another URL, the topic is asked of that URL's pool.
 *
 * @param nori Nori's websocket.
 * @param topic The topic.
 * @param decodeMessage How a message the server published on the topic is read.
 * @returns Observable emitting the topic's messages.
 */
const topicMessage$ = <TMessage>(nori: NoriWebsocket, topic: NoriTopic, decodeMessage: PushDecode<TMessage>): Observable<TMessage> =>
    nori.socket.url$.pipe(
        switchMap((url) =>
            nori
                .clientOf(url, nori.connection)
                .topic$(topic, decodeMessage, 'only')
                .pipe(catchError((error: unknown) => (error instanceof SeatPoolReleasedError ? EMPTY : throwError(() => error))))
        ),
        filter((event) => event.kind === 'received'),
        map(({ event }) => event)
    );

/**
 * One stream per Nori websocket, made the first time it is asked for and
 * shared by every listener after, so all of them share one server
 * subscription.
 *
 * @param make How the stream is made for a websocket.
 * @returns The stream for a websocket.
 */
const perSocket = <T>(make: (nori: NoriWebsocket) => Observable<T>) => {
    const made = new WeakMap<NoriWebsocket, Observable<T>>();
    return (nori: NoriWebsocket): Observable<T> => {
        const existing = made.get(nori);
        if (existing !== undefined) return existing;
        const stream = make(nori);
        made.set(nori, stream);
        return stream;
    };
};

/**
 * Returns an observable emitting the bridge's current processing state.
 *
 * Reads the `state.bridge` topic, ignoring the state while the server does
 * not know it yet (its fields `'unknown'`), as that is no valid state data.
 *
 * The observable emits objects containing the current stage, slot/block input/output
 * positions, elapsed time in seconds, and details about the last finalized job.
 *
 * The server sends the topic's current value when one subscribes; the stream
 * is shared and replays the latest state to every subscriber.
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting bridge state updates.
 */
export const bridgeStateTopic$ = perSocket((nori) =>
    topicMessage$(nori, 'state.bridge', decodeBridgeStateUpdate).pipe(
        map(({ extension }) => extension),
        filter((extension) => extension.elapsed_sec !== 'unknown'),
        shareReplay({ bufferSize: 1, refCount: true })
    )
);

/**
 * Returns an observable emitting bridge timing data related to transition notices.
 *
 * Reads the `timings.notices.transition` topic: raw transition timing
 * metadata from the bridge, without transformation.
 *
 * The server sends the topic's current value when one subscribes; the stream
 * is shared and replays the latest timings to every subscriber.
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting transition timing updates.
 */
export const bridgeTimingsTopic$ = perSocket((nori) =>
    topicMessage$(nori, 'timings.notices.transition', decodeTransitionTiming).pipe(shareReplay({ bufferSize: 1, refCount: true }))
);

/**
 * Returns an observable emitting the current Ethereum finality state.
 *
 * Reads the `state.eth` topic, ignoring the state while the server does not
 * know it yet (its fields `'unknown'`).
 *
 * Emits the latest known finality slot and block number from the Ethereum network.
 * The server sends the topic's current value when one subscribes; the stream
 * is shared and replays the latest state to every subscriber.
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting Ethereum finality state updates.
 */
export const ethStateTopic$ = perSocket((nori) =>
    topicMessage$(nori, 'state.eth', decodeEthStateUpdate).pipe(
        map(({ extension }) => extension),
        filter((extension) => extension.latest_finality_block_number !== 'unknown'),
        shareReplay({ bufferSize: 1, refCount: true })
    )
);

/**
 * Returns an observable emitting the prover pipeline's transition notices,
 * as they happen (`notices.transition.*`). The topic is live only, so the
 * stream is shared without replay.
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting each transition notice.
 */
export const transitionNoticesTopic$ = perSocket((nori) =>
    topicMessage$(nori, 'notices.transition.*', decodeTransitionNotice).pipe(share())
);

/**
 * Returns an observable emitting Nori's services starting and heartbeating
 * (`notices.system.*`). The topic is live only, so the stream is shared
 * without replay.
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting each system notice.
 */
export const systemNoticesTopic$ = perSocket((nori) => topicMessage$(nori, 'notices.system.*', decodeSystemNotice).pipe(share()));

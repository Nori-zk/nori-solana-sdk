import {
    type AllSystemNoticeMessages,
    type AllTransitionNoticeMessages,
    type KeyTransitionStageMessageTypes,
    type WebSocketServiceTopicSubscriptionMessage,
} from '@nori-zk/pts-types';
import { catchError, EMPTY, filter, map, type Observable, share, shareReplay, switchMap, throwError } from 'rxjs';
import { type SeatedSubscriptionEvent, SeatPoolReleasedError } from '../connection/transport/websocket/seatPool.js';
import { type NoriTopic, type NoriWebsocket } from './noriWebsocket.js';

/** Each Nori websocket's topic streams, one per topic, so listeners share one server subscription. */
const topicsBySocket = new WeakMap<NoriWebsocket, Map<NoriTopic, Observable<WebSocketServiceTopicSubscriptionMessage>>>();

/** The topics the server sends its current value on when one subscribes; every other topic is live only. */
const TOPICS_WITH_CURRENT_VALUE: ReadonlySet<NoriTopic> = new Set<NoriTopic>([
    'state.bridge',
    'state.eth',
    'timings.notices.transition',
]);

/**
 * Returns an observable emitting one topic's messages. The topic goes
 * through the seat pool of the URL Nori's websocket connects to, asked for by
 * the websocket's own connection machine, which owns the topics the
 * connections share: the pool subscribes it on the server on every socket
 * that comes to serve while anyone listens, and unsubscribes it when the last
 * listener stops. Nori's websocket is the only way to its topics, so each
 * asks for an `only` seat. When the websocket moves to another URL, the topic
 * is asked of that URL's pool. Every listener shares the one server
 * subscription; on a topic the server sends its current value for, a
 * listener joining later gets the latest message the first listener received.
 *
 * @param nori Nori's websocket.
 * @param topic The topic.
 * @returns Observable emitting the topic's messages.
 */
const getTopic$ = (nori: NoriWebsocket, topic: NoriTopic) => {
    let topics = topicsBySocket.get(nori);
    if (topics === undefined) {
        topics = new Map();
        topicsBySocket.set(nori, topics);
    }
    let topic$ = topics.get(topic);
    if (topic$ === undefined) {
        topic$ = nori.socket.url$
            .pipe(
                switchMap((url) =>
                    nori
                        .clientOf(url, nori.connection)
                        .topic$<WebSocketServiceTopicSubscriptionMessage>(topic, 'only')
                        .pipe(catchError((error: unknown) => (error instanceof SeatPoolReleasedError ? EMPTY : throwError(() => error))))
                ),
                filter(
                    (event): event is Extract<SeatedSubscriptionEvent<WebSocketServiceTopicSubscriptionMessage>, { kind: 'received' }> =>
                        event.kind === 'received'
                ),
                map(({ event }) => event)
            )
            .pipe(TOPICS_WITH_CURRENT_VALUE.has(topic) ? shareReplay({ bufferSize: 1, refCount: true }) : share());
        topics.set(topic, topic$);
    }
    return topic$;
};

/**
 * Returns an observable emitting the bridge's current processing state.
 *
 * Filters for messages from the `state.bridge` topic, ignoring any with `elapsed_sec`
 * set to `'unknown'`, as those do not represent valid state data.
 *
 * The observable emits objects containing the current stage, slot/block input/output
 * positions, elapsed time in seconds, and details about the last finalized job—
 * if known.
 *
 * The stream is shared and replays the latest state to every subscriber.
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting bridge state updates.
 */
export const bridgeStateTopic$ = (nori: NoriWebsocket) =>
    (
        getTopic$(nori,'state.bridge').pipe(
            // Suppress events when the state is 'unknown'
            filter(
                (message) =>
                    message.topic === 'state.bridge' &&
                    message.extension.elapsed_sec !== 'unknown'
            ),
            map((message) => message.extension)
        ) as Observable<{
            stage_name: KeyTransitionStageMessageTypes;
            input_slot: number;
            input_block_number: number;
            output_slot: number;
            output_block_number: number;
            elapsed_sec: number;
            last_finalized_job:
                | 'unknown'
                | {
                      input_slot: number;
                      input_block_number: number;
                      output_slot: number;
                      output_block_number: number;
                  };
        }>
    ).pipe(shareReplay({ bufferSize: 1, refCount: true }));

/**
 * Returns an observable emitting bridge timing data related to transition notices.
 *
 * Filters for messages from the `timings.notices.transition` topic.
 * Emits raw transition timing metadata from the bridge without transformation.
 *
 * The stream is shared and replays the latest timings to every subscriber.
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting transition timing updates.
 */
export const bridgeTimingsTopic$ = (nori: NoriWebsocket) =>
    getTopic$(nori,'timings.notices.transition').pipe(
        filter(
            (message): message is Extract<
                WebSocketServiceTopicSubscriptionMessage,
                { topic: 'timings.notices.transition' }
            > => message.topic === 'timings.notices.transition'
        ),
        shareReplay({ bufferSize: 1, refCount: true })
    );

/**
 * Returns an observable emitting the current Ethereum finality state.
 *
 * Filters for messages from the `state.eth` topic, discarding any with
 * `latest_finality_block_number` set to `'unknown'`.
 *
 * Emits the latest known finality slot and block number from the Ethereum network.
 * The stream is shared and replays the latest state to every subscriber.
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting Ethereum finality state updates.
 */
export const ethStateTopic$ = (nori: NoriWebsocket) =>
    (
        getTopic$(nori,'state.eth').pipe(
            // Suppress events when the state is 'unknown'
            filter(
                (message) =>
                    message.topic === 'state.eth' &&
                    message.extension.latest_finality_block_number !== 'unknown'
            ),
            map((message) => message.extension)
        ) as Observable<{
            latest_finality_block_number: number;
            latest_finality_slot: number;
        }>
    ).pipe(shareReplay({ bufferSize: 1, refCount: true }));

/**
 * Returns an observable emitting the prover pipeline's transition notices,
 * as they happen (`notices.transition.*`).
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting each transition notice.
 */
export const transitionNoticesTopic$ = (nori: NoriWebsocket) =>
    getTopic$(nori,'notices.transition.*') as Observable<AllTransitionNoticeMessages>;

/**
 * Returns an observable emitting Nori's services starting and heartbeating
 * (`notices.system.*`).
 *
 * @param nori Nori's websocket.
 * @returns Observable emitting each system notice.
 */
export const systemNoticesTopic$ = (nori: NoriWebsocket) =>
    getTopic$(nori,'notices.system.*') as Observable<AllSystemNoticeMessages>;

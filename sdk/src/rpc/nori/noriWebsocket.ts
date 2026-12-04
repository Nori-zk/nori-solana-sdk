import { type WebSocketServiceTopicSubscriptionMessage } from '@nori-zk/pts-types';
import { defer, filter, finalize, map, merge, type Observable } from 'rxjs';
import { type ConnectionProbeMachine } from '../connection/probe/ConnectionProbeGraph.impl.js';
import { type NetworkMachine } from '../connection/network.impl.js';
import { type ReconnectingWebSocketConfig, type ReconnectingWebSocketSubject } from '../connection/websocket.js';
import { websocketConnection } from '../connection/websocketConnection.impl.js';
import {
    type PooledTransport,
    type SeatedSubscriptionEvent,
    type SeatPriority,
    type SubscriptionEvent,
} from '../connection/websocketSeatPool.js';

/** Nori's websocket server. */
export const DEFAULT_NORI_WEBSOCKET_URL = 'wss://wss.solana.nori.it.com';

/** A topic Nori's websocket server publishes. */
export type NoriTopic = WebSocketServiceTopicSubscriptionMessage['topic'];

/** The topics of Nori's websocket, each through the seat pool. */
export interface NoriTopics {
    /**
     * One topic: `hasSeat` or `noSeat` as that changes, and while it has a seat, `acknowledged` each time it is
     * subscribed on a socket and each message the server publishes on it. It carries on across sockets.
     */
    topic$<TMessage extends WebSocketServiceTopicSubscriptionMessage>(
        topic: NoriTopic,
        priority: SeatPriority
    ): Observable<SeatedSubscriptionEvent<TMessage>>;
}

/**
 * Whether a message received is one the server published on `topic`.
 *
 * @param topic The topic.
 * @param message A message received.
 * @returns Whether it belongs to the topic.
 */
const isMessageFor = (topic: NoriTopic, message: unknown): message is WebSocketServiceTopicSubscriptionMessage =>
    typeof message === 'object' && message !== null && 'topic' in message && message.topic === topic;

/**
 * What Nori's websocket gives for its topics. Its client is its topics,
 * through the seat pool. Its server never answers a subscribe and never
 * refuses one, so a topic subscribed on a socket is accepted when the
 * subscribe is sent. No message of its server is known to say there are too
 * many subscriptions or pushes.
 */
const noriWebsocketTransport: PooledTransport<ReconnectingWebSocketSubject<unknown>, unknown, NoriTopics, NoriTopic> = {
    clientOn: (_socket, _url, subscribe$) => ({
        topic$: <TMessage extends WebSocketServiceTopicSubscriptionMessage>(topic: NoriTopic, priority: SeatPriority) =>
            subscribe$<TMessage>(topic, priority),
    }),
    subscriptionOnSession$: (socket, socketNumber, topic): Observable<SubscriptionEvent<unknown>> =>
        merge(
            // Listened for first, then subscribed on this socket.
            socket.pipe(
                filter((message) => isMessageFor(topic, message)),
                map((message): SubscriptionEvent<unknown> => ({ kind: 'notification', result: message }))
            ),
            defer(() => {
                socket.nextOn(socketNumber, { method: 'subscribe', topic });
                return of<SubscriptionEvent<unknown>>({ kind: 'acknowledged' });
            })
        ).pipe(
            // Unsubscribed on this socket when it ends here; dropped if this socket has already gone.
            finalize(() => socket.nextOn(socketNumber, { method: 'unsubscribe', topic }))
        ),
    closeIndicatesTooManySubscriptions: () => false,
    refusalIndicatesTooManySubscriptions: () => false,
    closeIndicatesTooManyPushes: () => false,
    messageIndicatesTooManyPushes: () => false,
    // A topic's message is about Nori's server, not about one slot or block of a chain.
    positionOfPush: () => undefined,
};

/**
 * Opens Nori's reconnecting websocket, with the server's ping/pong
 * heartbeat: a ping once nothing has been received for a heartbeat, and
 * nothing received for `pongTimeoutMultiplier` heartbeats counts as a drop.
 * It serves no network to check, so a socket that opens serves. Its topics
 * are the topics of `topics.ts`.
 *
 * @param config The URL (default: `DEFAULT_NORI_WEBSOCKET_URL`), the attempts allowed and the timings.
 * @param network The running network machine the connection follows.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param heartBeatInterval How long without receiving anything before a ping, in ms (default: 3000).
 * @param pongTimeoutMultiplier How many heartbeats without receiving anything before reconnecting (default: 2).
 * @returns The running connection machine, with its socket, its probe and `clientOf(url, machine)`.
 */
export function noriWebsocket(
    config: Partial<ReconnectingWebSocketConfig<unknown>>,
    network: NetworkMachine,
    networkConnectionProbe: Pick<ConnectionProbeMachine, 'checkNow'>,
    heartBeatInterval: number = 3000,
    pongTimeoutMultiplier: number = 2
) {
    return websocketConnection<unknown, NoriTopics, NoriTopic>({
        heartbeat: {
            ping: { method: 'ping' },
            isPong: (message) => typeof message === 'object' && message !== null && 'data' in message && message.data === 'pong',
            intervalMs: heartBeatInterval,
            timeoutMs: heartBeatInterval * pongTimeoutMultiplier,
        },
        ...config,
        url: config.url ?? DEFAULT_NORI_WEBSOCKET_URL,
        network,
        networkConnectionProbe,
        transport: noriWebsocketTransport,
    });
}

/** Nori's reconnecting websocket: its running connection machine, socket, probe and clients. */
export type NoriWebsocket = ReturnType<typeof noriWebsocket>;

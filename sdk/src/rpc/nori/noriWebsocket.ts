import { type WebSocketServiceTopicSubscriptionMessage } from '@nori-zk/pts-types';
import { defer, filter, finalize, map, merge, type Observable, of } from 'rxjs';
import { type ConnectionProbeMachine } from '../connection/probe/connectionProbe.impl.js';
import { type NetworkMachine } from '../connection/network.impl.js';
import { type ReconnectingWebSocketConfig, type ReconnectingWebSocketSubject } from '../connection/transport/websocket/websocket.js';
import { websocketConnection, type WebSocketMessageKinds } from '../connection/transport/websocket/websocketConnection.impl.js';
import { decodeNoriMessage, type NoriReceived } from './noriMessages.js';
import {
    type PooledTransport,
    type SeatedSubscriptionEvent,
    type SeatPriority,
    type SubscriptionEvent,
} from '../connection/transport/websocket/seatPool.js';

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

/** A message Nori's websocket sends: subscribing to a topic, unsubscribing from one, or a ping. */
type NoriRequest = { method: 'subscribe' | 'unsubscribe'; topic: NoriTopic } | { method: 'ping' };

/**
 * Whether a message received is one the server published on a topic: the only kind that names one.
 *
 * @param message A message received.
 * @returns `true` for a topic message.
 */
const isTopicMessage = (message: NoriReceived) => 'topic' in message;

/**
 * Whether a message received is the reply to a ping.
 *
 * @param message A message received.
 * @returns `true` for a pong.
 */
const isPong = (message: NoriReceived) => 'data' in message;

/**
 * What Nori's websocket gives for its topics. Its client is its topics,
 * through the seat pool. Its server never answers a subscribe and never
 * refuses one, so a topic subscribed on a socket is accepted when the
 * subscribe is sent. No message of its server is known to say there are too
 * many subscriptions or pushes.
 */
const noriWebsocketTransport: PooledTransport<ReconnectingWebSocketSubject<NoriRequest, NoriReceived>, NoriReceived, NoriTopics, NoriTopic> = {
    clientOn: (_socket, _url, subscribe$) => ({
        topic$: <TMessage extends WebSocketServiceTopicSubscriptionMessage>(topic: NoriTopic, priority: SeatPriority) =>
            subscribe$<TMessage>(topic, priority),
    }),
    subscriptionOnSession$: (socket, socketNumber, topic): Observable<SubscriptionEvent<unknown>> =>
        merge(
            // Listened for first, then subscribed on this socket.
            socket.pipe(
                filter(isTopicMessage),
                filter((message) => message.topic === topic),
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
 * How Nori's websocket messages are told apart: a message received on a
 * topic is a push, any other a reply; a message sent subscribing to or
 * unsubscribing from a topic is a subscribe or an unsubscribe, any other a
 * request.
 */
const noriMessageKinds: WebSocketMessageKinds<NoriRequest, NoriReceived> = {
    received: (message) => (isTopicMessage(message) ? 'push' : 'reply'),
    sent: ({ method }) => {
        if (method === 'subscribe') return 'subscribe';
        if (method === 'unsubscribe') return 'unsubscribe';
        return 'request';
    },
};

/**
 * Opens Nori's reconnecting websocket, with the server's ping/pong
 * heartbeat: a ping once nothing has been received for a heartbeat, and
 * nothing received for `pongTimeoutMultiplier` heartbeats counts as a drop.
 *
 * @param config The URL (default: `DEFAULT_NORI_WEBSOCKET_URL`), the attempts allowed and the timings.
 * @param network The running network machine the connection follows.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param heartBeatInterval How long without receiving anything before a ping, in ms (default: 3000).
 * @param pongTimeoutMultiplier How many heartbeats without receiving anything before reconnecting (default: 2).
 * @returns The transport (`Transport`): the running connection machine, its socket, its probe and `clientOf(url, machine)`.
 */
export function noriWebsocket(
    config: Partial<ReconnectingWebSocketConfig<NoriRequest, NoriReceived>>,
    network: NetworkMachine,
    networkConnectionProbe: ConnectionProbeMachine,
    heartBeatInterval: number = 3000,
    pongTimeoutMultiplier: number = 2
) {
    return websocketConnection({
        decode: decodeNoriMessage,
        heartbeat: {
            ping: { method: 'ping' },
            isPong,
            intervalMs: heartBeatInterval,
            timeoutMs: heartBeatInterval * pongTimeoutMultiplier,
        },
        ...config,
        url: config.url ?? DEFAULT_NORI_WEBSOCKET_URL,
        network,
        networkConnectionProbe,
        transport: noriWebsocketTransport,
        messageKinds: noriMessageKinds,
    });
}

/** Nori's reconnecting websocket: its running connection machine, socket, probe and clients. */
export type NoriWebsocket = ReturnType<typeof noriWebsocket>;

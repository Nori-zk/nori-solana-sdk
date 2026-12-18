import { type WebSocketServiceTopicSubscriptionMessage } from '@nori-zk/pts-types';
import { type RunningMachineSet } from '@yaw-rx/ystate';
import { defer, filter, finalize, map, merge, type Observable, of } from 'rxjs';
import { type ConnectionProbeMachine } from '../connection/probe/connectionProbe.impl2.js';
import { type NetworkMachine } from '../connection/network.impl2.js';
import { type WebsocketTransport } from '../connection/transport/transport2.js';
import { type ReconnectingWebSocketConfig } from '../connection/transport/websocket/websocket2.js';
import {
    type ConnectionSocket,
    type WebSocketConnection,
    websocketConnection,
    type WebSocketMessageKinds,
} from '../connection/transport/websocket/websocketConnection.impl2.js';
import { type WebSocketConnectionGraph } from '../connection/transport/websocket/websocketConnection2.js';
import { decodeNoriMessage, type NoriReceived } from './noriMessages.js';
import {
    decodedPush,
    type PooledTransport,
    type PushDecode,
    type SeatedSubscriptionEvent,
    type SeatPriority,
    type SubscriptionEvent,
} from '../connection/transport/websocket/seatPool2.js';

/** Nori's websocket server. */
export const DEFAULT_NORI_WEBSOCKET_URL = 'wss://wss.solana.nori.it.com';

/** A topic Nori's websocket server publishes. */
export type NoriTopic = WebSocketServiceTopicSubscriptionMessage['topic'];

/** The topics of Nori's websocket, each through the seat pool. */
export interface NoriTopics {
    /**
     * One topic: `hasSeat` or `noSeat` as that changes, and while it has a seat, `acknowledged` each time it is
     * subscribed on a socket and each message the server publishes on it, as `decodeMessage` reads it. It carries on
     * across sockets.
     */
    topic$<TMessage>(
        topic: NoriTopic,
        decodeMessage: PushDecode<TMessage>,
        priority: SeatPriority
    ): Observable<SeatedSubscriptionEvent<TMessage>>;
}

/** A message Nori's websocket sends subscribing to a topic, or unsubscribing from one. */
interface NoriTopicRequest {
    method: 'subscribe' | 'unsubscribe';
    topic: NoriTopic;
}

/** A ping Nori's websocket sends. */
interface NoriPing {
    method: 'ping';
}

/** A message Nori's websocket sends: subscribing to a topic, unsubscribing from one, or a ping. */
type NoriRequest = NoriTopicRequest | NoriPing;

/** Nori's reconnecting websocket, as its connection holds it. */
type NoriSocket = ConnectionSocket<NoriRequest, NoriReceived>;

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
 * One topic on one of the websocket's sockets, the one numbered
 * `socketNumber`: listened for first, then subscribed on that socket, which
 * the server accepts as it is sent; unsubscribed on that same socket when it
 * ends, and dropped if that socket has already gone.
 *
 * @param socket Nori's reconnecting websocket.
 * @param socketNumber The socket to make it on, as `serving$` numbers them.
 * @param topic The topic.
 * @param decodeMessage How the topic's messages are read; one of no shape it knows is dropped with a warning.
 * @returns The server accepting it, then each message it publishes on the topic.
 */
function topicOnSocket$<TMessage>(
    socket: NoriSocket,
    socketNumber: number,
    topic: NoriTopic,
    decodeMessage: PushDecode<TMessage>
): Observable<SubscriptionEvent<TMessage>> {
    const accepted: SubscriptionEvent<TMessage> = { kind: 'acknowledged' };
    return merge(
        socket.pipe(
            filter(isTopicMessage),
            filter((message) => message.topic === topic),
            map((message) => decodedPush(message, decodeMessage, `Nori's ${topic} topic`)),
            filter((message) => message !== undefined),
            map((message): SubscriptionEvent<TMessage> => ({ kind: 'notification', result: message }))
        ),
        defer(() => {
            socket.nextOn(socketNumber, { method: 'subscribe', topic });
            return of(accepted);
        })
    ).pipe(finalize(() => socket.nextOn(socketNumber, { method: 'unsubscribe', topic })));
}

/**
 * What Nori's websocket gives for its topics. Its raw client is its topics,
 * through the seat pool. Its server never answers a subscribe and never
 * refuses one, so a topic subscribed on a socket is accepted when the
 * subscribe is sent. No message of its server is known to say there are too
 * many subscriptions or pushes.
 */
const noriWebsocketTransport: PooledTransport<NoriSocket, NoriReceived, NoriTopics, NoriTopic> = {
    createRawClient: (_socket, subscribe$) => ({
        topic$: (topic, decodeMessage, priority) => subscribe$(topic, decodeMessage, priority),
    }),
    subscriptionOnSession$: (socket, socketNumber, topic, decodeMessage) => topicOnSocket$(socket, socketNumber, topic, decodeMessage),
    closeIndicatesTooManySubscriptions: () => false,
    refusalIndicatesTooManySubscriptions: () => false,
    closeIndicatesTooManyPushes: () => false,
    messageIndicatesTooManyPushes: () => false,
    // A topic's message is about Nori's server, not about one slot or block of a chain.
    pushPosition: () => undefined,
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

/** Nori's reconnecting websocket transport: its running connection machine, socket, probe, raw clients and clients, its topics. */
export interface NoriWebsocket
    extends WebSocketConnection<
            typeof WebSocketConnectionGraph.nodes,
            typeof WebSocketConnectionGraph.edges,
            NoriRequest,
            NoriReceived,
            NoriTopics
        >,
        WebsocketTransport<
            typeof WebSocketConnectionGraph.nodes,
            typeof WebSocketConnectionGraph.edges,
            RunningMachineSet<typeof WebSocketConnectionGraph.nodes, typeof WebSocketConnectionGraph.edges>,
            NoriSocket,
            NoriTopics,
            NoriTopics
        > {}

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
 * @returns The transport (`WebsocketTransport`): the running connection machine, its socket, its probe,
 *   `rawClient$(tenantMachine)`, and `client$(tenantMachine)`, which is its raw client: its topics.
 */
export function noriWebsocket(
    config: Partial<ReconnectingWebSocketConfig<NoriRequest, NoriReceived>>,
    network: NetworkMachine,
    networkConnectionProbe: ConnectionProbeMachine,
    heartBeatInterval: number = 3000,
    pongTimeoutMultiplier: number = 2
): NoriWebsocket {
    const connection = websocketConnection({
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
    return {
        ...connection,
        client$: connection.rawClient$,
    } satisfies NoriWebsocket;
}

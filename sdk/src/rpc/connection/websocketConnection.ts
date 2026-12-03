import { define, type StateUnion } from '@yaw-rx/ystate';
import { connectionOf, wrongNetworkOf } from './connection.js';

const { nodes, edges } = connectionOf({});
const wrongNetwork = wrongNetworkOf({});

/** The node a websocket has besides `connectionOf`'s: it stopped trying. */
const socketNodes = { gaveUp: { error: '' } };

/** The edges a websocket has besides `connectionOf`'s: its socket dropping, and giving up. */
const socketEdges = {
    droppedWhileConnecting: { from: 'connecting', to: 'waitingToRetry', on: 'dropped.next' },
    droppedWhileReady: { from: 'ready', to: 'waitingToRetry', on: 'dropped.next' },
    attemptsRanOut: { from: 'connecting', to: 'gaveUp', on: 'attemptsRanOut.next' },
    retryRequested: { from: 'gaveUp', to: 'connecting', on: 'retry.next' },
    wentOfflineAfterGivingUp: { from: 'gaveUp', to: 'offline', on: 'networkWentOffline.next' },
    closedAfterGivingUp: { from: 'gaveUp', to: 'closed', on: 'close.next' },
} as const;

/**
 * The node and edges for a websocket over its endpoint's limit:
 * `overwhelmed`, an unstable state, which still serves the subscriptions on
 * the socket.
 *
 * - From `ready` when the endpoint indicates too many subscriptions on a
 *   socket that stays up (`becameOverwhelmed`).
 * - From `connecting` when reconnecting with one subscription fewer, after
 *   the socket closed without a reason while the internet was working
 *   (`reconnectedWithFewerSubscriptions`).
 * - Back to `ready` once the reduced set of subscriptions is in place on the
 *   socket (`relieved`).
 * - As from `ready`, a failed read checks again, going offline pauses it,
 *   closing ends it, and the socket dropping waits to retry.
 */
const overwhelmed = {
    nodes: { overwhelmed: { ...nodes.ready } },
    edges: {
        becameOverwhelmed: { from: 'ready', to: 'overwhelmed', on: 'overwhelmed.next' },
        reconnectedWithFewerSubscriptions: {
            from: 'connecting',
            to: 'overwhelmed',
            on: 'reconnectedWithFewerSubscriptions.next',
        },
        relieved: { from: 'overwhelmed', to: 'ready', on: 'relieved.next' },
        recheckStartedWhileOverwhelmed: { from: 'overwhelmed', to: 'connecting', on: 'readFailed.next' },
        wentOfflineWhileOverwhelmed: { from: 'overwhelmed', to: 'offline', on: 'networkWentOffline.next' },
        closedWhileOverwhelmed: { from: 'overwhelmed', to: 'closed', on: 'close.next' },
        droppedWhileOverwhelmed: { from: 'overwhelmed', to: 'waitingToRetry', on: 'dropped.next' },
    } as const,
};

/**
 * Whether requests and subscriptions can run over a websocket to one URL
 * (`connectionOf`): Ethereum's, Solana's or Nori's. Its socket is held in
 * `connecting` and the nodes that serve, and closed in every other node. No
 * node is a dead end.
 *
 * - `connecting` opens a socket, unless it holds one, then checks it. A
 *   socket that fails, does not open in time or fails its check is
 *   `waitingToRetry`, or `gaveUp` when that was the last attempt allowed.
 * - A held socket that its probe finds failed, or a reconnect asked for,
 *   goes to `waitingToRetry`.
 * - `overwhelmed`: over the endpoint's limit, an unstable state; it still serves.
 * - `gaveUp`: the attempts allowed ran out. It holds the last `error` and
 *   connects again on `retry`, or when the network comes back online.
 */
export const WebSocketConnectionGraph = define({
    nodes: { ...nodes, ...overwhelmed.nodes, ...socketNodes },
    edges: { ...edges, ...overwhelmed.edges, ...socketEdges },
});

/**
 * A websocket that is asked which network it serves:
 * `WebSocketConnectionGraph`, and `wrongNetwork` (`wrongNetworkOf`), which
 * connects again on a fresh socket after a wait that doubles with each
 * failed check (`wrongNetworkRechecked`). An Ethereum node's websocket
 * answers `eth_chainId`, so this is its graph.
 */
export const WebSocketConnectionWithWrongNetworkGraph = define({
    nodes: { ...nodes, ...wrongNetwork.nodes, ...overwhelmed.nodes, ...socketNodes },
    edges: {
        ...edges,
        ...wrongNetwork.edges,
        ...overwhelmed.edges,
        ...socketEdges,
        wrongNetworkRechecked: { from: 'wrongNetwork', to: 'connecting', on: 'recheckDue.next' },
    },
});

/** A websocket connection's state: a node of the graph and its data. */
export type WebSocketConnectionState = StateUnion<typeof WebSocketConnectionGraph.nodes>;

/** A network-checked websocket connection's state: a node of the graph and its data. */
export type WebSocketConnectionWithWrongNetworkState = StateUnion<typeof WebSocketConnectionWithWrongNetworkGraph.nodes>;

// /** @deprecated `WebSocketConnectionGraph`. */
// export const RateLimitedWebSocketGraph = WebSocketConnectionGraph;
//
// /** @deprecated `WebSocketConnectionState`. */
// export type RateLimitedWebSocketState = WebSocketConnectionState;
//
// /** @deprecated `WebSocketConnectionWithWrongNetworkGraph`. */
// export const RateLimitedWebSocketWithWrongNetworkGraph = WebSocketConnectionWithWrongNetworkGraph;
//
// /** @deprecated `WebSocketConnectionWithWrongNetworkState`. */
// export type RateLimitedWebSocketWithWrongNetworkState = WebSocketConnectionWithWrongNetworkState;

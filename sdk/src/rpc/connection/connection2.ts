import { type HttpConnectionState } from './transport/http/httpConnection2.js';
import { type WebSocketConnectionState, type WebSocketConnectionWithWrongNetworkState } from './transport/websocket/websocketConnection2.js';

/** The nodes a connection serves requests in: `ready`, and `overwhelmed` where a graph spreads `pacedOf`. */
export const SERVING_NODES: readonly (HttpConnectionState | WebSocketConnectionState | WebSocketConnectionWithWrongNetworkState)['node'][] = [
    'ready',
    'overwhelmed',
];

/**
 * A connection to an endpoint: whether requests can run against it. Graphs
 * whose machine is this spread its nodes and edges and add their own: one
 * whose check can find another network adds `wrongNetworkOf`; the HTTP
 * connection and the wallet add what becomes of `ready` from their probe
 * and their chain (`connectionReadyOutcomesEdges`); the websocket, the
 * socket dropping. No node is a dead end.
 *
 * - `connecting` reaches the endpoint and checks it, once. Its outcome
 *   edges race on that single check, shared per entry into `connecting`.
 * - `ready`: it serves, with what the check found and when.
 * - A read that fails against it sends `readFailed`: `ready` to `connecting`
 *   at once.
 * - `waitingToRetry` connects again after a wait that doubles with each
 *   failed check, read from its own `failedChecks`.
 * - Going offline pauses everything in `offline`; coming back online
 *   connects at once.
 * - Its owner ends it with `stop()`.
 *
 * @returns The nodes and edges.
 */
export const connectionOf = () => ({
    nodes: {
        connecting: { failedChecks: 0 },
        ready: { uri: '', checkedAt: 0 },
        waitingToRetry: { uri: '', failedChecks: 0, error: '' },
        offline: {},
    },
    edges: {
        healthCheckPassed: { from: 'connecting', to: 'ready', on: 'checkFoundExpectedNetwork.next' },
        healthCheckFailed: { from: 'connecting', to: 'waitingToRetry', on: 'checkFailed.next' },

        recheckStarted: { from: 'ready', to: 'connecting', on: 'readFailed.next' },
        retryStarted: { from: 'waitingToRetry', to: 'connecting', on: 'retryDue.next' },

        wentOfflineWhileConnecting: { from: 'connecting', to: 'offline', on: 'networkWentOffline.next' },
        wentOfflineWhileReady: { from: 'ready', to: 'offline', on: 'networkWentOffline.next' },
        wentOfflineWhileWaitingToRetry: { from: 'waitingToRetry', to: 'offline', on: 'networkWentOffline.next' },
        cameOnline: { from: 'offline', to: 'connecting', on: 'networkCameOnline.next' },
    } as const,
});

/**
 * A connection whose check finds which network the endpoint serves:
 * `wrongNetwork`, where it serves another, with what it found and what was
 * expected, for the message. Graphs spread it next to `connectionOf`'s
 * nodes and edges: the HTTP connection, the wallet and a websocket whose
 * endpoint can be asked its network. A connection whose check cannot ask
 * the network does not, so the node is never a dead end.
 *
 * @returns The node and edges.
 */
export const wrongNetworkOf = () => ({
    nodes: {
        wrongNetwork: { uri: '', found: '', expected: '', failedChecks: 0 },
    },
    edges: {
        wrongNetworkFound: { from: 'connecting', to: 'wrongNetwork', on: 'checkFoundOtherNetwork.next' },
        wentOfflineOnWrongNetwork: { from: 'wrongNetwork', to: 'offline', on: 'networkWentOffline.next' },
    } as const,
});

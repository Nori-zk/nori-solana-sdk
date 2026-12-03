import { parseJsonWithBigInts } from '@solana/rpc-spec-types';
import { map, switchMap } from 'rxjs';
import { type HealthCheck } from '../connection/connection.impl.js';
import { type TransportFailure } from '../connection/connectionCheck.js';
import { type ConnectionProbeMachine } from '../connection/connectionProbe.impl.js';
import { resolveHealthCheckTimings } from '../connection/healthCheckTimings.js';
import {
    jsonRpcErrorOf,
    jsonRpcHeartbeat,
    jsonRpcRequest$,
    type JsonRpcSubscription,
    jsonRpcSubscriptionOnSocket$,
    webSocketRpc,
    type WebSocketRpc,
} from '../connection/jsonRpcWebsocket.js';
import { type NetworkMachine } from '../connection/network.impl.js';
import { type ReconnectingWebSocketConfig } from '../connection/websocket.js';
import { websocketConnection } from '../connection/websocketConnection.impl.js';
import { type PooledTransport } from '../connection/websocketSeatPool.js';

/**
 * The websocket address of an HTTP(S) Solana RPC endpoint: the same host and
 * path over `ws(s)://`, where Solana RPC nodes serve their subscriptions.
 *
 * @param rpcUrl The HTTP(S) RPC endpoint.
 * @returns Its websocket address.
 */
export function solanaWebsocketUrlOf(rpcUrl: string): string {
    return rpcUrl.replace(/^http(s?):\/\//, 'ws$1://');
}

/**
 * Parses a message from a Solana node's websocket: as plain JSON, except a
 * push's result, whose integers are read as `bigint` the way `@solana/kit`
 * reads them, so a u64 such as lamports keeps its exact value. Everything
 * else (ids, subscription numbers, error codes) stays a plain number.
 *
 * @param event The message event.
 * @returns The message.
 */
const solanaMessageOf = (event: MessageEvent): unknown => {
    const raw = event.data as string;
    const message = JSON.parse(raw) as { params?: { result?: unknown } };
    if (message.params?.result !== undefined)
        message.params.result = (parseJsonWithBigInts(raw) as { params: { result: unknown } }).params.result;
    return message;
};

/**
 * What a Solana node's websocket gives for its subscriptions: its client is
 * JSON-RPC over the socket (`webSocketRpc`), whose subscriptions go through
 * the seat pool, and one subscription on one socket is
 * `jsonRpcSubscriptionOnSocket$`.
 *
 * What its endpoints send (WEBSOCKET-LIMITS.md):
 * - Too many subscriptions: Solana's public endpoint closes with 1013
 *   "Too many subscriptions attempted"; Agave refuses a subscribe with
 *   `-32603` "Node subscription limit reached"; Helius refuses with `-32006`.
 * - Too many pushes: Helius closes with 1008 "Slow consumer". Solana's public
 *   endpoint gives no useful message, so its pushes cuts are closes without a
 *   reason.
 *
 * @param timeoutMs How long a request or a subscribe waits for its reply, once sent.
 * @returns The transport.
 */
const solanaWebsocketTransport = (timeoutMs: number): PooledTransport<unknown, WebSocketRpc, JsonRpcSubscription> => ({
    clientOn: (socket, _url, subscribe$) => webSocketRpc(socket, timeoutMs, subscribe$),
    subscriptionOnSocket$: (socket, socketNumber, subscription) => jsonRpcSubscriptionOnSocket$(socket, socketNumber, subscription, timeoutMs),
    closeIndicatesTooManySubscriptions: (failure: TransportFailure) => failure.code === 1013,
    // Agave's `-32603` "Node subscription limit reached", and Helius's `-32006`. `-32603` alone is any internal error,
    // so it counts only with a message naming the limit.
    replyIndicatesTooManySubscriptions: (message: unknown) => {
        const error = jsonRpcErrorOf(message);
        return error?.code === -32006 || (error?.code === -32603 && /subscription limit/i.test(error.message ?? ''));
    },
    // CHECKME: Helius's 1008 "Slow consumer" is from its documentation, not from our tests
    // (WEBSOCKET-LIMITS.md, "Documented, not tested").
    closeIndicatesTooManyPushes: (failure: TransportFailure) => failure.code === 1008 && /slow consumer/i.test(failure.reason),
    messageIndicatesTooManyPushes: () => false,
});

/**
 * Opens a Solana RPC node's reconnecting websocket, which the Solana changes
 * machine subscribes on. A Solana node's websocket serves subscriptions only,
 * so each socket is checked by one subscription the node acknowledges
 * (`slotSubscribe`, then `slotUnsubscribe`); its cluster is checked over
 * http, whose checked URL the websocket follows unless the app gives its own.
 * Once nothing has been received for a check interval it pings
 * (`jsonRpcHeartbeat`), so a quiet socket that died is found.
 *
 * @param config The websocket URL, the attempts allowed and the timings.
 * @param network The running network machine the connection follows.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @returns The running connection machine, with its socket, its probe and `clientOf(url, machine)`.
 */
export function solanaWebsocket(
    config: ReconnectingWebSocketConfig<unknown>,
    network: NetworkMachine,
    networkConnectionProbe: Pick<ConnectionProbeMachine, 'event$'>
) {
    const { healthCheckIntervalMs, healthCheckTimeoutMs } = resolveHealthCheckTimings(config);
    return websocketConnection<unknown, undefined, WebSocketRpc, JsonRpcSubscription>({
        heartbeat: jsonRpcHeartbeat(healthCheckIntervalMs),
        ...config,
        deserializer: solanaMessageOf,
        network,
        networkConnectionProbe,
        transport: solanaWebsocketTransport(healthCheckTimeoutMs),
        checkHealth: (socket, url) =>
            jsonRpcRequest$(socket, 'slotSubscribe', [], healthCheckTimeoutMs).pipe(
                switchMap((subscriptionId) => jsonRpcRequest$(socket, 'slotUnsubscribe', [subscriptionId], healthCheckTimeoutMs)),
                map(
                    (): Extract<HealthCheck<undefined>, { outcome: 'onExpectedNetwork' }> => ({
                        outcome: 'onExpectedNetwork',
                        url,
                        health: undefined,
                        checkedAt: Date.now(),
                    })
                )
            ),
        canFindAnotherNetwork: false,
    });
}

/** A Solana RPC node's reconnecting websocket: its running connection machine, socket, probe and clients. */
export type SolanaWebsocket = ReturnType<typeof solanaWebsocket>;

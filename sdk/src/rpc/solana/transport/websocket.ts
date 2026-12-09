import { parseJsonWithBigInts } from '@solana/rpc-spec-types';
import { type Observable, of } from 'rxjs';
import { SOLANA_NETWORKS, type SolanaNetwork } from '../../../chains/solana.const.js';
import { type TransportFailure } from '../../connection/probe/check.js';
import { type ConnectionProbeMachine } from '../../connection/probe/connectionProbe.impl.js';
import { resolveHealthCheckTimings } from '../../connection/healthCheckTimings.js';
import { isAnything, isBigInt, isExactStructure } from '../../../utils/validation/index.js';
import {
    decodeJsonRpc,
    isJsonRpcPush,
    jsonRpcHeartbeat,
    jsonRpcMessageKinds,
    type JsonRpcReceived,
    type JsonRpcRequest,
    type JsonRpcSocket,
    type JsonRpcSubscription,
    jsonRpcSubscriptionOnSocket$,
    pushSchema,
    webSocketRpc,
    type WebSocketRpc,
} from '../../connection/transport/websocket/jsonRpc.js';
import { type NetworkMachine } from '../../connection/network.impl.js';
import { type ReconnectingWebSocketConfig } from '../../connection/transport/websocket/websocket.js';
import { websocketConnection } from '../../connection/transport/websocket/websocketConnection.impl.js';
import { type PooledTransport, SubscriptionRefusedError } from '../../connection/transport/websocket/seatPool.js';

/** The public Solana clusters' public websocket endpoints, each with its genesis hash. */
export const PUBLIC_SOLANA_WEBSOCKETS = {
    mainnet: { url: 'wss://api.mainnet-beta.solana.com', genesisHash: SOLANA_NETWORKS.mainnet.genesisHash },
    devnet: { url: 'wss://api.devnet.solana.com', genesisHash: SOLANA_NETWORKS.devnet.genesisHash },
    testnet: { url: 'wss://api.testnet.solana.com', genesisHash: SOLANA_NETWORKS.testnet.genesisHash },
} as const satisfies Record<SolanaNetwork, { url: string; genesisHash: string }>;

/** A push parsed with `bigint`s: its subscription number is a `bigint` too, and only its result is taken. */
const pushWithBigIntsSchema = { ...pushSchema, params: { subscription: isBigInt, result: isAnything } };

/**
 * How a Solana node's websocket text becomes a JSON-RPC message: as plain
 * JSON, except a push's result, whose integers are read as `bigint` the way
 * `@solana/kit` reads them, so a u64 such as lamports keeps its exact value.
 * Everything else (ids, subscription numbers, error codes) stays a plain
 * number.
 *
 * @param text A message's text.
 * @returns The message, or `undefined` for one of no JSON-RPC shape.
 */
const decodeSolanaJsonRpc = (text: string): JsonRpcReceived | undefined => {
    const message = decodeJsonRpc(text);
    if (message === undefined || !isJsonRpcPush(message)) return message;
    const withBigInts: unknown = parseJsonWithBigInts(text);
    if (!isExactStructure(withBigInts, pushWithBigIntsSchema)) return message;
    return { ...message, params: { ...message.params, result: withBigInts.params.result } };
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
const solanaWebsocketTransport = (
    timeoutMs: number
): PooledTransport<JsonRpcSocket, JsonRpcReceived, WebSocketRpc, JsonRpcSubscription> => ({
    clientOn: (socket, _url, subscribe$) => webSocketRpc(socket, timeoutMs, subscribe$),
    subscriptionOnSession$: (socket, socketNumber, subscription) => jsonRpcSubscriptionOnSocket$(socket, socketNumber, subscription, timeoutMs),
    closeIndicatesTooManySubscriptions: (failure: TransportFailure) => failure.code === 1013,
    // Agave's `-32603` "Node subscription limit reached", and Helius's `-32006`. `-32603` alone is any internal error,
    // so it counts only with a message naming the limit.
    refusalIndicatesTooManySubscriptions: (refusal: unknown) =>
        refusal instanceof SubscriptionRefusedError &&
        (refusal.code === -32006 || (refusal.code === -32603 && /subscription limit/i.test(refusal.message))),
    // CHECKME: Helius's 1008 "Slow consumer" is from its documentation, not from our tests
    // (WEBSOCKET-LIMITS.md, "Documented, not tested").
    closeIndicatesTooManyPushes: (failure: TransportFailure) => failure.code === 1008 && /slow consumer/i.test(failure.reason),
    messageIndicatesTooManyPushes: () => false,
    positionOfPush: slotOfPush,
});

/**
 * The slot a Solana push is about: an account's, logs' or signature's
 * `context.slot`, or a slot push's own `slot`. Pushes are parsed with
 * `bigint`s (`solanaMessageOf`), so either may already be one.
 *
 * @param push A push's result.
 * @returns The slot, or `undefined`.
 */
const slotOfPush = (push: unknown): bigint | undefined => {
    if (typeof push !== 'object' || push === null) return undefined;
    const context = 'context' in push && typeof push.context === 'object' && push.context !== null ? push.context : undefined;
    const contextSlot = context !== undefined && 'slot' in context ? context.slot : undefined;
    const found = contextSlot ?? ('slot' in push ? push.slot : undefined);
    return typeof found === 'bigint' ? found : typeof found === 'number' ? BigInt(found) : undefined;
};

/**
 * Opens a Solana RPC node's reconnecting websocket, which the Solana changes
 * machine subscribes on. A Solana node's websocket cannot be asked its
 * chain, so the configuration gives it (`genesisHash`).
 * Once nothing has been received for a check interval it sends `getHealth`
 * (`jsonRpcHeartbeat`), which every Solana node answers, so a quiet socket
 * that died is found.
 *
 * @param config The websocket URL, the attempts allowed and the timings.
 * @param network The running network machine the connection follows.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param genesisHash The genesis hash the configuration gives the websocket: its chain, which it cannot be asked.
 * @param chainPosition$ Solana's current finalized slot, from its clock, which each subscription's lag is measured against.
 * @returns The transport (`Transport`): the running connection machine, its socket, its probe and `clientOf(url, machine)`.
 */
export function solanaWebsocket(
    config: ReconnectingWebSocketConfig<JsonRpcRequest, JsonRpcReceived>,
    network: NetworkMachine,
    networkConnectionProbe: ConnectionProbeMachine,
    genesisHash: string,
    chainPosition$: Observable<bigint>
) {
    const { healthCheckIntervalMs, healthCheckTimeoutMs } = resolveHealthCheckTimings(config);
    return websocketConnection({
        heartbeat: jsonRpcHeartbeat('getHealth', healthCheckIntervalMs),
        ...config,
        decode: decodeSolanaJsonRpc,
        network,
        networkConnectionProbe,
        transport: solanaWebsocketTransport(healthCheckTimeoutMs),
        askChain: () => of(genesisHash),
        expectedChain: genesisHash,
        chainPosition$,
        messageKinds: jsonRpcMessageKinds,
    });
}

/** A Solana RPC node's reconnecting websocket: its running connection machine, socket, probe and clients. */
export type SolanaWebsocket = ReturnType<typeof solanaWebsocket>;

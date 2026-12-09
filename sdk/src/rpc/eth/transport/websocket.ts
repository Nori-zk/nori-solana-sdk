import { type RunningMachine } from '@yaw-rx/ystate';
import { BrowserProvider, Network } from 'ethers';
import { firstValueFrom, type Observable } from 'rxjs';
import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { type TransportFailure } from '../../connection/probe/check.js';
import { type ConnectionProbeMachine } from '../../connection/probe/connectionProbe.impl.js';
import { resolveHealthCheckTimings } from '../../connection/healthCheckTimings.js';
import {
    decodeJsonRpc,
    isJsonRpcErrorReply,
    jsonRpcHeartbeat,
    jsonRpcMessageKinds,
    type JsonRpcReceived,
    type JsonRpcRequest,
    jsonRpcRequest$,
    type JsonRpcSocket,
    type JsonRpcSubscription,
    jsonRpcSubscriptionOnSocket$,
    webSocketRpc,
    type WebSocketRpc,
} from '../../connection/transport/websocket/jsonRpc.js';
import { type NetworkMachine } from '../../connection/network.impl.js';
import { type ReconnectingWebSocketConfig } from '../../connection/transport/websocket/websocket.js';
import { websocketConnection } from '../../connection/transport/websocket/websocketConnection.impl.js';
import { type PooledTransport, SubscriptionRefusedError } from '../../connection/transport/websocket/seatPool.js';
import { blockOfPush } from '../blockNumber.js';
import { chainId$ } from '../chainId.js';

/**
 * What an Ethereum node's websocket gives for its subscriptions: its client
 * is JSON-RPC over the socket (`webSocketRpc`), whose requests go onto the
 * socket and whose subscriptions go through the seat pool, and one
 * subscription on one socket is `jsonRpcSubscriptionOnSocket$`.
 *
 * What its endpoints send (WEBSOCKET-LIMITS.md):
 * - Too many subscriptions: reth refuses a subscribe with `-32006`, Alchemy
 *   with `-32603`; dRPC closed with 1008 "Limit exceeded" on 2026-11-30.
 * - Too many pushes: dRPC sends an unsolicited code 36 "Subscription limit
 *   exceeded", or answers a request with code 15, then drops the socket.
 *
 * @param timeoutMs How long a request or a subscribe waits for its reply, once sent.
 * @returns The transport.
 */
const ethereumWebsocketTransport = (
    timeoutMs: number
): PooledTransport<JsonRpcSocket, JsonRpcReceived, WebSocketRpc, JsonRpcSubscription> => ({
    clientOn: (socket, _url, subscribe$) => webSocketRpc(socket, timeoutMs, subscribe$),
    subscriptionOnSession$: (socket, socketNumber, subscription) => jsonRpcSubscriptionOnSocket$(socket, socketNumber, subscription, timeoutMs),
    // CHECKME: dRPC's close 1008 "Limit exceeded" is from the 2026-11-30 runs, which WEBSOCKET-LIMITS.md's amendment
    // says cannot be trusted.
    closeIndicatesTooManySubscriptions: (failure: TransportFailure) => failure.code === 1008 && /limit exceeded/i.test(failure.reason),
    // reth's `-32006` "Too many subscriptions on the connection", and Alchemy's `-32603`. `-32603` alone is any internal
    // error, so it counts only with a message naming the limit.
    refusalIndicatesTooManySubscriptions: (refusal: unknown) =>
        refusal instanceof SubscriptionRefusedError &&
        (refusal.code === -32006 || (refusal.code === -32603 && /subscription limit|too many subscriptions/i.test(refusal.message))),
    closeIndicatesTooManyPushes: () => false,
    // CHECKME: dRPC's code 36 and code 15 are from runs WEBSOCKET-LIMITS.md's amendment says cannot be trusted.
    messageIndicatesTooManyPushes: (message) =>
        isJsonRpcErrorReply(message) && (message.error.code === 36 || message.error.code === 15),
    positionOfPush: blockOfPush,
});

/**
 * Opens an Ethereum node's reconnecting websocket (a `wss://` RPC URL),
 * checking on each socket that it serves the expected chain (`eth_chainId`,
 * then `eth_blockNumber`), so the connection has `wrongNetwork`. Once nothing
 * has been received for a check interval it sends `eth_chainId`
 * (`jsonRpcHeartbeat`), which every Ethereum node answers, so a quiet socket
 * that died is found.
 *
 * @param config The websocket URL, the attempts allowed and the timings.
 * @param network The running network machine the connection follows.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param expectedChainId The chain the proof request queue lives on.
 * @param chainPosition$ Ethereum's current block, from its clock, which each subscription's lag is measured against.
 * @returns The transport (`Transport`): the running connection machine, its socket, its probe, `clientOf(url, machine)`, and:
 *   - `providerOf(url, machine)`: an ethers provider over that client, on the expected chain (ethers never detects
 *     it). A request the socket cannot carry, or that gets no reply within the timeout, fails as disconnected.
 */
export function ethereumWebsocket(
    config: ReconnectingWebSocketConfig<JsonRpcRequest, JsonRpcReceived>,
    network: NetworkMachine,
    networkConnectionProbe: ConnectionProbeMachine,
    expectedChainId: bigint,
    chainPosition$: Observable<bigint>
) {
    const { healthCheckIntervalMs, healthCheckTimeoutMs } = resolveHealthCheckTimings(config);
    const connection = websocketConnection({
        heartbeat: jsonRpcHeartbeat('eth_chainId', healthCheckIntervalMs),
        ...config,
        decode: decodeJsonRpc,
        network,
        networkConnectionProbe,
        transport: ethereumWebsocketTransport(healthCheckTimeoutMs),
        askChain: (socket) =>
            chainId$((method) => jsonRpcRequest$(socket, method, [], healthCheckTimeoutMs)),
        expectedChain: expectedChainId.toString(),
        chainPosition$,
        messageKinds: jsonRpcMessageKinds,
    });

    // One ethers provider per URL and machine, over its client.
    const providers = new Map<string, WeakMap<RunningMachine, EthereumProvider>>();
    const providerOf = (url: string, machine: RunningMachine): EthereumProvider => {
        const byMachine = providers.get(url) ?? new WeakMap<RunningMachine, EthereumProvider>();
        providers.set(url, byMachine);
        const made = byMachine.get(machine);
        if (made !== undefined) return made;
        const client = connection.clientOf(url, machine);
        const provider = new BrowserProvider(
            {
                // ethers takes an EIP-1193 provider, whose `request` returns a promise.
                request: ({ method, params }) =>
                    firstValueFrom(client.request$(method, Array.isArray(params) ? params : params === undefined ? [] : [params])),
            },
            Network.from(expectedChainId),
            { staticNetwork: Network.from(expectedChainId) }
        );
        byMachine.set(machine, provider);
        return provider;
    };

    return { ...connection, providerOf };
}

/** An Ethereum node's websocket transport: its running connection machine, socket, probe, clients and providers. */
export type EthereumWebsocket = ReturnType<typeof ethereumWebsocket>;

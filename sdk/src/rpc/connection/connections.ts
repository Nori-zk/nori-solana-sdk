import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { type RunningMachine } from '@yaw-rx/ystate';
import { type BrowserProvider, isError } from 'ethers';
import {
    catchError,
    combineLatest,
    defer,
    distinctUntilChanged,
    EMPTY,
    filter,
    map,
    merge,
    type MonoTypeOperatorFunction,
    NEVER,
    type Observable,
    of,
    ReplaySubject,
    startWith,
    switchMap,
    take,
    takeUntil,
    throwError,
} from 'rxjs';
import { type ChainClock, chainPositionEstimateOf$ } from '../../chains/chainClock.impl.js';
import { ETHEREUM_NETWORKS } from '../../chains/ethereum.const.js';
import { createEthereumClockMachine } from '../../chains/ethereumClock.impl.js';
import { createSolanaClockMachine } from '../../chains/solanaClock.impl.js';
import { messageOf } from '../../utils/messageOf.js';
import { type Eip1193EventProvider, type Eip1193Events, requestErrorCode } from '../eth/eip1193.js';
import { EthRpcTransportError } from '../eth/errors.js';
import { ethereumHttp, type EthereumHttp } from '../eth/transport/http.js';
import { ethereumWallet, type EthereumWallet } from '../eth/transport/wallet/ethereumWallet.impl.js';
import { ethereumWebsocket, type EthereumWebsocket } from '../eth/transport/websocket.js';
import { startNoriBridgeInfraTransitions } from '../nori/noriBridgeInfraTransitions.impl.js';
import { noriWebsocket } from '../nori/noriWebsocket.js';
import { arrived } from '../nori/state.js';
import { bridgeStateTopic$, ethStateTopic$ } from '../nori/topics.js';
import { type TransactionSendingSigner } from '@solana/kit';
import { SolanaRpcTransportError } from '../solana/errors.js';
import { solanaWallet, type SolanaWallet } from '../solana/transport/wallet/solanaWallet.impl.js';
import {
    PUBLIC_SOLANA_CLUSTERS,
    type SolanaCluster,
    solanaHttp,
    type SolanaHttp,
    type SolanaRpc,
} from '../solana/transport/http.js';
import { PUBLIC_SOLANA_WEBSOCKETS, solanaWebsocket, type SolanaWebsocket } from '../solana/transport/websocket.js';
import {
    type ApiMethodTransportSupport,
    type ConfiguredTransports,
    type EthereumOrder,
    type ProvidedTransports,
    providedSubscriptionTransports,
    providedTransportsFor,
    type RequestKind,
    type RequestTransport,
    seatPriorityOf,
    type SubscriptionTransport,
    TransportsNotProvidedError,
} from './apiMethodTransportSupport.js';
import { checkConnectionsOptions } from './connectionsOptionsChecks.js';
import { SERVING_NODES } from './connection.js';
import { RequestNotSentError } from './transport/http/grants.js';
import { ConnectionNotReadyError, type TransportName, type TransportState } from './connectionNotReady.js';
import { type ConnectionProbeMachine } from './probe/connectionProbe.impl.js';
import { type HealthCheckTimings } from './healthCheckTimings.js';
import { type JsonRpcSubscription } from './transport/websocket/jsonRpc.js';
import { createNetworkMachine } from './network.impl.js';
import { createNetworkConnectionProbeMachine } from './probe/probes/network/networkProbe.impl.js';
import { createTestEndpointsConnectionProbeMachine, type NetworkOptions } from './probe/probes/network/testEndpointsProbe.impl.js';
import { type SeatedSubscriptionEvent, SeatPoolReleasedError } from './transport/websocket/seatPool.js';
import { isNode, type RunningNode } from '@yaw-rx/ystate/selectors';

/** The transports that can serve subscriptions on Ethereum. */
const ETHEREUM_SUBSCRIPTION_TRANSPORTS: readonly RequestTransport[] = ['websocket', 'wallet'];

/** What makes up the Ethereum chain object: the transports the app configured. */
export interface EthereumTransports {
    http?: Pick<EthereumHttp, 'connection' | 'connectionProbe' | 'providerOf' | 'load$' | 'close'>;
    websocket?: Pick<
        EthereumWebsocket,
        'connection' | 'connectionProbe' | 'socket' | 'providerOf' | 'clientOf' | 'metrics$' | 'warnings$' | 'messagesPerSecond$'
    >;
    wallet?: EthereumWallet;
}

/** What makes up the Solana chain object: the RPC endpoints and the websocket, each when the app configured it. */
export interface SolanaTransports {
    http?: Pick<SolanaHttp, 'connection' | 'connectionProbe' | 'rpcOf' | 'load$' | 'close'>;
    websocket?: Pick<SolanaWebsocket, 'connection' | 'connectionProbe' | 'socket' | 'clientOf' | 'metrics$' | 'warnings$' | 'messagesPerSecond$'>;
    /** The user's Solana wallet, which signs and sends the app's Solana transactions. */
    wallet?: SolanaWallet;
}

/**
 * Whether a request was never sent, as is or as ethers wraps it: its
 * connection moved on from the endpoint, or closed, while it waited.
 *
 * @param error A failure.
 * @returns `true` when it was never sent.
 */
function notSent(error: unknown): boolean {
    const inner =
        typeof error === 'object' && error !== null && 'error' in error
            ? error.error
            : undefined;
    return error instanceof RequestNotSentError || inner instanceof RequestNotSentError;
}

/**
 * Whether a failure means a request never reached the node, rather than
 * the node answering with an error: our transport errors, a request the
 * grants never sent (as is, or as ethers wraps it), ethers' network,
 * timeout and server errors, and EIP-1193's disconnected codes.
 *
 * @param error A failure.
 * @returns `true` when the node was never reached.
 */
function neverReachedNode(error: unknown): boolean {
    const inner =
        typeof error === 'object' && error !== null && 'error' in error
            ? error.error
            : undefined;
    if (error instanceof EthRpcTransportError || notSent(error)) return true;
    if (
        isError(error, 'NETWORK_ERROR') ||
        isError(error, 'TIMEOUT') ||
        isError(error, 'SERVER_ERROR')
    )
        return true;
    return [requestErrorCode(error), requestErrorCode(inner)].some(
        (code) => code === 4900 || code === 4901
    );
}

/**
 * A transport's client while its machine is usable.
 *
 * @param name The transport's name, for the error.
 * @param transport The transport's states and its client, or `undefined` when not configured.
 * @param nodes The nodes it is usable in.
 * @param notConfigured The error for a transport the app did not configure.
 * @returns A function giving the subscriber's client once, or erroring with `ConnectionNotReadyError`
 *   (or `notConfigured`'s error).
 */
function readyOf<TClient>(
    name: TransportName,
    transport: { state$: Observable<RunningNode>; current(subscriber: RunningMachine): TClient | undefined } | undefined,
    nodes: readonly string[],
    notConfigured: () => Error = () => new Error(`${name} is not configured.`)
): (subscriber: RunningMachine) => Observable<TClient> {
    return (subscriber) =>
        transport === undefined
            ? throwError(notConfigured)
            : transport.state$.pipe(
                  take(1),
                  map((state) => {
                      const client = transport.current(subscriber);
                      if (!nodes.includes(state.node) || client === undefined)
                          throw new ConnectionNotReadyError([{ transport: name, state }]);
                      return client;
                  })
              );
}

/**
 * A wallet's states, as far as being usable is concerned: the wallet
 * machine's own node (`lookingForWallets`, `noWalletFound`,
 * `choosingWallet`) until its connection starts, at the first wallet in use,
 * and the connection's nodes from then on.
 *
 * @param wallet The Ethereum or Solana wallet machine.
 * @returns Its states.
 */
function walletState$(wallet: EthereumWallet['wallet'] | SolanaWallet['wallet']): Observable<RunningNode> {
    const state$: Observable<RunningNode> = wallet.state$;
    const connection$: Observable<RunningMachine> = wallet.connection$;
    return merge(
        state$.pipe(takeUntil(connection$)),
        connection$.pipe(switchMap((connection) => connection.state$))
    );
}

/**
 * The configurer's order for one kind of request, as given. With no order
 * given, the one configured transport that can serve it is used; with
 * several, the configurer must give the order. A transport the given order
 * names that was not provided is left out when an API method's transport
 * support is applied (`providedSupportedTransportsInConfigurersOrder`).
 *
 * @param kind The kind of request, for the error.
 * @param given The configurer's order, if any.
 * @param capable The transports that can serve it.
 * @param configured Which transports are configured.
 * @returns The configurer's order.
 */
function orderFor<TTransport extends RequestTransport>(
    kind: RequestKind,
    given: TTransport[] | undefined,
    capable: TTransport[],
    configured: (transport: TTransport) => boolean
): TTransport[] {
    if (given !== undefined) return given;
    const available = capable.filter(configured);
    if (available.length <= 1) return available;
    throw new Error(
        `Several Ethereum transports can serve ${kind} (${available.join(', ')}): give ethereum.order.${kind}.`
    );
}

/**
 * How often Ethereum's chain changes machines poll while no transport can subscribe, by default: one slot, as a new
 * block comes no more often.
 */
export const DEFAULT_ETHEREUM_POLL_INTERVAL_MS = ETHEREUM_NETWORKS.sepolia.secondsPerSlot * 1000;

/** How often Solana's chain changes machines poll while its websocket does not serve, by default. */
export const DEFAULT_SOLANA_POLL_INTERVAL_MS = 5_000;

/** Whether a failure is the pool being released as its channel moved on: the asker asks the next pool. */
const releasedAsTheChannelMovedOn = (error: unknown): boolean => error instanceof SeatPoolReleasedError;

/**
 * The Ethereum chain object over the transports the app configured: each
 * transport with its machine and `close()` (the wallet also `ready$()`, to
 * sign), and `forCalls$`, `forLogs$` and `subscriptionsOf`, which go
 * through them in the configurer's order with an API method's transport
 * support applied.
 *
 * @param transports The configured transports.
 * @param order The configurer's order per kind of request.
 * @param pollIntervalMs How often the chain changes machine polls while no transport can subscribe (default: one
 *   slot, 12 s: a new block comes no more often).
 * @returns The chain object.
 */
export function ethereumChain(
    transports: EthereumTransports,
    order: EthereumOrder = {},
    pollIntervalMs = DEFAULT_ETHEREUM_POLL_INTERVAL_MS
) {
    const { http, websocket, wallet } = transports;
    const configured = (transport: RequestTransport) => transports[transport] !== undefined;
    const provided: ProvidedTransports = { http: configured('http'), websocket: configured('websocket'), wallet: configured('wallet') };
    const transportName = (transport: RequestTransport): TransportName => `ethereum.${transport}`;
    const configurersOrder: Record<RequestKind, RequestTransport[]> = {
        calls: orderFor('calls', order.calls, ['http', 'websocket', 'wallet'], configured),
        logs: orderFor('logs', order.logs, ['http', 'websocket', 'wallet'], configured),
        subscriptions: orderFor('subscriptions', order.subscriptions, ['websocket', 'wallet'], configured),
    };
    const configuredTransports: ConfiguredTransports = { chain: 'ethereum', order: configurersOrder, provided };

    /**
     * The transports a read of one kind goes through for an API method:
     * the configurer's order with its transport support applied, kept to
     * those provided.
     *
     * @throws As `providedSupportedTransportsInConfigurersOrder`.
     */
    const transportsFor = (kind: 'calls' | 'logs', support: ApiMethodTransportSupport): RequestTransport[] =>
        providedTransportsFor(support, configuredTransports, kind);

    /**
     * The transports an API method's trigger subscribes through: the
     * configurer's subscriptions order with its transport support applied,
     * kept to those provided; empty when it polls.
     *
     * @throws As `providedSubscriptionTransports`.
     */
    const subscriptionTransportsFor = (support: ApiMethodTransportSupport): SubscriptionTransport[] =>
        providedSubscriptionTransports(support, configurersOrder.subscriptions, provided, ETHEREUM_SUBSCRIPTION_TRANSPORTS, 'ethereum').filter(
            (transport) => transport !== 'http'
        );

    /**
     * A transport's states, as far as being usable is concerned: its
     * connection machine's, or the wallet's.
     *
     * @param transport The transport.
     * @returns Its states, or `undefined` when it is not configured.
     */
    const transportState$ = (transport: RequestTransport): Observable<RunningNode> | undefined =>
        transport === 'wallet' ? wallet && walletState$(wallet.wallet) : transports[transport]?.connection.state$;

    /**
     * The provider of a transport for a subscriber, while its machine is in
     * `state`: http's and the websocket's for the URL it serves over.
     */
    const providerIn = (transport: RequestTransport, state: RunningNode, subscriber: RunningMachine): EthereumProvider | undefined => {
        if (transport === 'wallet') return wallet?.current(subscriber);
        const { url } = state.data;
        if (typeof url !== 'string') return undefined;
        return transport === 'http' ? http?.providerOf(url, subscriber) : websocket?.providerOf(url, subscriber);
    };

    /**
     * Runs `op` on the first transport in `transportOrder` whose machine is
     * usable, its requests on the subscriber's turns; a request that never
     * reached the node tells that transport and runs `op` on the next. With
     * none left it errors with every transport's state
     * (`ConnectionNotReadyError`). Unsubscribing cancels it.
     */
    const runInOrder$ = <T>(
        transportOrder: () => RequestTransport[],
        subscriber: RunningMachine,
        op: (provider: EthereumProvider) => Observable<T>
    ): Observable<T> =>
        defer(() => {
            const inOrder = transportOrder();
            const notReady: TransportState[] = [];
            const attempt = (index: number): Observable<T> => {
                if (index >= inOrder.length)
                    return throwError(() => new ConnectionNotReadyError(notReady));
                const transport = inOrder[index];
                const state$ = transportState$(transport);
                if (state$ === undefined) return attempt(index + 1);
                return state$.pipe(
                    take(1),
                    switchMap((state) => {
                        const provider = SERVING_NODES.includes(state.node) ? providerIn(transport, state, subscriber) : undefined;
                        if (provider === undefined) {
                            notReady.push({ transport: transportName(transport), state });
                            return attempt(index + 1);
                        }
                        return op(provider).pipe(
                            catchError((error: unknown) => {
                                if (!neverReachedNode(error)) return throwError(() => error);
                                // The transport served, and the request got no response.
                                notReady.push({ transport: transportName(transport), state, noResponse: messageOf(error) });
                                return attempt(index + 1);
                            })
                        );
                    })
                );
            };
            return attempt(0);
        });

    const forCalls$ = <T>(
        subscriber: RunningMachine,
        op: (provider: EthereumProvider) => Observable<T>,
        support: ApiMethodTransportSupport = 'any'
    ): Observable<T> => runInOrder$(() => transportsFor('calls', support), subscriber, op);

    const forLogs$ = <T>(
        subscriber: RunningMachine,
        op: (provider: EthereumProvider) => Observable<T>,
        support: ApiMethodTransportSupport = 'any'
    ): Observable<T> => runInOrder$(() => transportsFor('logs', support), subscriber, op);

    /**
     * Whether a transport's machine is usable, as it changes.
     *
     * @param transport The transport.
     * @param whileConnecting Count it re-checking itself as usable.
     */
    const transportUsable$ = (transport: RequestTransport, whileConnecting = false): Observable<boolean> => {
        const state$ = transportState$(transport);
        return state$ === undefined
            ? of(false)
            : state$.pipe(
                  map(
                      (state) =>
                          SERVING_NODES.includes(state.node) || (whileConnecting && state.node === 'connecting')
                  ),
                  distinctUntilChanged()
              );
    };

    /** The transports of a list whose machine is usable, in that order, as it changes. */
    const usableInOrder$ = <TTransport extends RequestTransport>(inOrder: TTransport[], whileConnecting = false): Observable<TTransport[]> =>
        inOrder.length === 0
            ? NEVER.pipe(startWith([]))
            : combineLatest(inOrder.map((transport) => transportUsable$(transport, whileConnecting))).pipe(
                  map((usable) => inOrder.filter((_, i) => usable[i]))
              );

    const forTransport$ = <T>(
        transport: RequestTransport,
        subscriber: RunningMachine,
        op: (provider: EthereumProvider) => Observable<T>
    ): Observable<T> => runInOrder$(() => [transport], subscriber, op);

    /**
     * `eth_subscribe` on one transport, through that transport's pool on the
     * subscriber's behalf: whether it has a seat, the node accepting it each
     * time it is made, then each result. It is asked of the pool of the URL
     * (the websocket) or the wallet (the wallet) the transport serves now, and
     * asked again of the next one when that changes. It errors with
     * `ConnectionNotReadyError` when the transport is not configured.
     */
    const seatedSubscription$ = <T>(
        transport: SubscriptionTransport,
        params: unknown[],
        subscriber: RunningMachine,
        support: ApiMethodTransportSupport
    ): Observable<SeatedSubscriptionEvent<T>> => {
        const askedAgainOnRelease: MonoTypeOperatorFunction<SeatedSubscriptionEvent<T>> = catchError((error: unknown) =>
            releasedAsTheChannelMovedOn(error) ? EMPTY : throwError(() => error)
        );
        if (transport === 'websocket' && websocket !== undefined)
            return websocket.socket.url$.pipe(
                switchMap((url) =>
                    websocket
                        .clientOf(url, subscriber)
                        .subscription$<T>(
                            { subscribeMethod: 'eth_subscribe', params, unsubscribeMethod: 'eth_unsubscribe' },
                            seatPriorityOf(support, 'websocket')
                        )
                        .pipe(askedAgainOnRelease)
                )
            );
        if (transport === 'wallet' && wallet !== undefined)
            return wallet.uuid$.pipe(
                switchMap((uuid) =>
                    wallet.subscriptionsOf(uuid, subscriber).subscription$<T>(params, seatPriorityOf(support, 'wallet')).pipe(askedAgainOnRelease)
                )
            );
        return throwError(() => new ConnectionNotReadyError([{ transport: transportName(transport), notConfigured: true }]));
    };

    const chain = {
        /** Its transports as the app configured them: the configurer's order per kind of request, and which it provided. */
        configuredTransports,
        http: {
            connection: http?.connection,
            /** http's checks, each one shown as it happens. */
            connectionProbe: http?.connectionProbe,
            /** Each second's count of the requests through http's grants, and the rate after it. */
            load$: http?.load$ ?? NEVER,
            close: () => http?.close(),
        },
        websocket: {
            connection: websocket?.connection,
            /** The websocket's checks, each one shown as it happens. */
            connectionProbe: websocket?.connectionProbe,
            socket: websocket?.socket,
            /** Each second's measurements of the seat pool of the URL the websocket connects to. */
            metrics$: websocket?.metrics$ ?? NEVER,
            /** The `only` subscriptions that endpoint will not carry, as they change. */
            warnings$: websocket?.warnings$ ?? NEVER,
            close: () => websocket?.socket.complete(),
        },
        /**
         * The user's Ethereum wallet, when the app configured one: the wallet machine, with `chooseWallet(uuid)`,
         * `accountShare`, `connection$` (its connection, with `connectionProbe`, `load$`, `metrics$`, `warnings$` and
         * `switchToExpectedChain()`) and `stop()`; and `ready$(subscriber)`, its ethers provider while its connection
         * serves.
         */
        wallet:
            wallet &&
            Object.assign(wallet.wallet, {
                ready$: readyOf<BrowserProvider>(
                    transportName('wallet'),
                    { state$: walletState$(wallet.wallet), current: wallet.current },
                    SERVING_NODES
                ),
            }),
    };

    /** Whether any transport a read of one kind goes through for the support is usable, as it changes. */
    const callsUsable$ = (whileConnecting: boolean, support: ApiMethodTransportSupport = 'any', kind: 'calls' | 'logs' = 'calls') =>
        defer(() => usableInOrder$(transportsFor(kind, support), whileConnecting)).pipe(
            map((usable) => usable.length > 0),
            // A support the configuration cannot serve was refused when its API method was constructed.
            catchError(() => of(false)),
            distinctUntilChanged()
        );
    const walletProvider$ = (subscriber: RunningMachine): Observable<Eip1193EventProvider> =>
        wallet?.walletProvider$(subscriber) ?? NEVER;
    const walletEvents$: Observable<Eip1193Events> = wallet?.walletEvents$ ?? NEVER;
    internals.set(chain, {
        forCalls$,
        forLogs$,
        forTransport$,
        subscriptionTransportsFor,
        usableInOrder$,
        seatedSubscription$,
        pollIntervalMs,
        callsUsable$,
        transportUsable$,
        walletProvider$,
        walletEvents$,
    });
    return chain;
}

/** The Ethereum chain: its transports, each with its machine and `close()`, and the wallet's `ready$()`. */
export type Ethereum = ReturnType<typeof ethereumChain>;

/** What the sdk's own functions reach an Ethereum chain object through; not on the object. */
interface EthereumInternals {
    forCalls$<T>(
        subscriber: RunningMachine,
        op: (provider: EthereumProvider) => Observable<T>,
        support?: ApiMethodTransportSupport
    ): Observable<T>;
    forLogs$<T>(
        subscriber: RunningMachine,
        op: (provider: EthereumProvider) => Observable<T>,
        support?: ApiMethodTransportSupport
    ): Observable<T>;
    forTransport$<T>(
        transport: RequestTransport,
        subscriber: RunningMachine,
        op: (provider: EthereumProvider) => Observable<T>
    ): Observable<T>;
    subscriptionTransportsFor(support: ApiMethodTransportSupport): SubscriptionTransport[];
    usableInOrder$<TTransport extends RequestTransport>(inOrder: TTransport[], whileConnecting?: boolean): Observable<TTransport[]>;
    seatedSubscription$<T>(
        transport: SubscriptionTransport,
        params: unknown[],
        subscriber: RunningMachine,
        support: ApiMethodTransportSupport
    ): Observable<SeatedSubscriptionEvent<T>>;
    pollIntervalMs: number;
    callsUsable$(whileConnecting: boolean, support?: ApiMethodTransportSupport, kind?: 'calls' | 'logs'): Observable<boolean>;
    transportUsable$(transport: RequestTransport, whileConnecting?: boolean): Observable<boolean>;
    walletProvider$(subscriber: RunningMachine): Observable<Eip1193EventProvider>;
    walletEvents$: Observable<Eip1193Events>;
}

/** Each Ethereum chain object's internals. */
const internals = new WeakMap<object, EthereumInternals>();

/**
 * An Ethereum chain object's internals.
 *
 * @param ethereum An Ethereum chain object made by `ethereumChain`.
 * @returns Its internals.
 */
function internalsOf(ethereum: Ethereum): EthereumInternals {
    const found = internals.get(ethereum);
    if (found === undefined) throw new Error('Not an Ethereum chain made by createConnections.');
    return found;
}

/**
 * Runs `op` on the first usable transport of the chain's calls order with
 * an API method's transport support applied, its requests on the
 * subscriber's turns; a request in it that never reached the node tells
 * that transport and runs `op` on the next. With none left it errors with
 * every transport's state (`ConnectionNotReadyError`). Unsubscribing
 * cancels it.
 *
 * @param ethereum The chain.
 * @param subscriber The machine the requests are for.
 * @param op The read, given the provider.
 * @param support The API method's transport support (default: any transport in the configurer's order).
 * @returns What `op` emits.
 */
export function forCalls$<T>(
    ethereum: Ethereum,
    subscriber: RunningMachine,
    op: (provider: EthereumProvider) => Observable<T>,
    support: ApiMethodTransportSupport = 'any'
): Observable<T> {
    return internalsOf(ethereum).forCalls$(subscriber, op, support);
}

/**
 * As `forCalls$`, in the chain's logs order.
 *
 * @param ethereum The chain.
 * @param subscriber The machine the requests are for.
 * @param op The read, given the provider.
 * @param support The API method's transport support (default: any transport in the configurer's order).
 * @returns What `op` emits.
 */
export function forLogs$<T>(
    ethereum: Ethereum,
    subscriber: RunningMachine,
    op: (provider: EthereumProvider) => Observable<T>,
    support: ApiMethodTransportSupport = 'any'
): Observable<T> {
    return internalsOf(ethereum).forLogs$(subscriber, op, support);
}

/**
 * What one API method's Ethereum trigger subscribes through: the chain
 * changes machine's transports. Called on construction of the API method,
 * so a support the configuration cannot serve is refused there.
 *
 * @param ethereum The Ethereum chain.
 * @param support The API method's transport support.
 * @returns
 *   - `transports`: the transports the trigger subscribes through, in order.
 *   - `subscribable$`: those whose machine is usable, in order, as it changes.
 *   - `seatedSubscription$(transport, params, subscriber)`: `eth_subscribe` on one of them through its pool: whether
 *     it has a seat, the node accepting it, then each result.
 *   - `pollIntervalMs`: how often to poll while none can subscribe.
 * @throws As `providedSubscriptionTransports`, when the configuration cannot serve the support.
 */
export function subscriptionsOf(ethereum: Ethereum, support: ApiMethodTransportSupport = 'any') {
    const { subscriptionTransportsFor, usableInOrder$, seatedSubscription$, pollIntervalMs } = internalsOf(ethereum);
    const inOrder = subscriptionTransportsFor(support);
    return {
        /** The transports the trigger subscribes through, in order; it asks no other transport's pool for a seat. */
        transports: inOrder,
        subscribable$: usableInOrder$(inOrder),
        seatedSubscription$: <T>(transport: SubscriptionTransport, params: unknown[], subscriber: RunningMachine) =>
            seatedSubscription$<T>(transport, params, subscriber, support),
        pollIntervalMs,
    };
}

/**
 * Whether any transport an Ethereum read goes through for an API method is
 * usable, as it changes; the reading machines gate on it.
 *
 * @param ethereum An Ethereum chain object.
 * @param whileConnecting Count a transport re-checking itself as usable: a
 *   failed request sends it there, and what that failure was is decided
 *   once the check settles.
 * @param support The API method's transport support (default: any transport in the configurer's order).
 * @param kind Whether Ethereum's calls or logs order applies (default: calls).
 * @returns `true` while a call could be made.
 */
export function ethereumCallsUsable$(
    ethereum: Ethereum,
    whileConnecting = false,
    support: ApiMethodTransportSupport = 'any',
    kind: 'calls' | 'logs' = 'calls'
): Observable<boolean> {
    return internals.get(ethereum)?.callsUsable$(whileConnecting, support, kind) ?? of(false);
}

/**
 * Runs `op` on one transport of the Ethereum chain, as `forCalls$` does on
 * its calls order: a request that never reached the node tells the
 * transport, and an unusable transport errors with its state
 * (`ConnectionNotReadyError`).
 *
 * @param ethereum The Ethereum chain.
 * @param transport The transport.
 * @param subscriber The machine the requests are for.
 * @param op The read, given the transport's provider.
 * @returns What `op` emits.
 */
export function forTransport$<T>(
    ethereum: Ethereum,
    transport: RequestTransport,
    subscriber: RunningMachine,
    op: (provider: EthereumProvider) => Observable<T>
): Observable<T> {
    return internalsOf(ethereum).forTransport$(transport, subscriber, op);
}

/**
 * Whether one transport of the Ethereum chain is usable, as it changes.
 *
 * @param ethereum The Ethereum chain.
 * @param transport The transport.
 * @param whileConnecting Count it re-checking itself as usable.
 * @returns `true` while it is usable.
 */
export function transportUsable$(
    ethereum: Ethereum,
    transport: RequestTransport,
    whileConnecting = false
): Observable<boolean> {
    return internals.get(ethereum)?.transportUsable$(transport, whileConnecting) ?? of(false);
}

/**
 * The Ethereum chain's wallet's EIP-1193 provider, once the user's wallet is
 * chosen: its requests on the subscriber's turns, its events the wallet's own.
 *
 * @param ethereum The Ethereum chain.
 * @param subscriber The machine the requests are for.
 * @returns The chosen wallet's provider; nothing without a wallet.
 */
export function walletProviderOf$(ethereum: Ethereum, subscriber: RunningMachine): Observable<Eip1193EventProvider> {
    return internals.get(ethereum)?.walletProvider$(subscriber) ?? NEVER;
}

/**
 * The Ethereum chain's wallet's events alone, once the user's wallet is
 * chosen: what follows the wallet without making a request.
 *
 * @param ethereum The Ethereum chain.
 * @returns The chosen wallet's events; nothing without a wallet.
 */
export function walletEventsOf$(ethereum: Ethereum): Observable<Eip1193Events> {
    return internals.get(ethereum)?.walletEvents$ ?? NEVER;
}

/**
 * Solana's configurer's order, which is fixed: Solana reads go over its
 * http, and its subscriptions over its websocket. An API method's transport
 * support is applied to it as to Ethereum's.
 */
const SOLANA_ORDER: Record<RequestKind, RequestTransport[]> = {
    calls: ['http'],
    logs: ['http'],
    subscriptions: ['websocket'],
};

/**
 * The Solana chain object: its RPC endpoints (`http`), which serve every
 * read, and its websocket, which serves its subscriptions, and the user's
 * wallet, which signs; each with its machine and `close()`.
 *
 * @param transports The transports.
 * @param pollIntervalMs How often the Solana changes machine polls while the websocket is not open (default: 5 s).
 * @returns The Solana chain object.
 */
export function solanaChain({ http, websocket, wallet }: SolanaTransports, pollIntervalMs = DEFAULT_SOLANA_POLL_INTERVAL_MS) {
    // Solana's wallet only signs and sends, so it is no request transport.
    const provided: ProvidedTransports = { http: http !== undefined, websocket: websocket !== undefined };
    const configuredTransports: ConfiguredTransports = { chain: 'solana', order: SOLANA_ORDER, provided };

    /**
     * Runs `op` on the RPC of the endpoint whose check passed while http
     * serves requests (`ready`, `overwhelmed`), its requests on the
     * subscriber's turns; a request that failed to reach the node errors with
     * http's state and that request's error (`noResponse`). Otherwise it
     * errors with http's state, or as not configured when the app gave none
     * (`ConnectionNotReadyError`). Unsubscribing cancels it.
     */
    const forSolana$ = <T>(subscriber: RunningMachine, op: (rpc: SolanaRpc) => Observable<T>): Observable<T> =>
        http === undefined
            ? throwError(() => new ConnectionNotReadyError([{ transport: 'solana.http', notConfigured: true }]))
            : http.connection.state$.pipe(
            take(1),
            switchMap((state) => {
                const rpc =
                    state.node === 'ready' || state.node === 'overwhelmed'
                        ? http.rpcOf(state.data.url, subscriber)
                        : undefined;
                if (rpc === undefined)
                    return throwError(() => new ConnectionNotReadyError([{ transport: 'solana.http', state }]));
                return op(rpc).pipe(
                    catchError((error: unknown) => {
                        if (!(error instanceof SolanaRpcTransportError) && !(error instanceof RequestNotSentError))
                            return throwError(() => error);
                        // http served, and the request got no response.
                        return throwError(
                            () => new ConnectionNotReadyError([{ transport: 'solana.http', state, noResponse: messageOf(error) }])
                        );
                    })
                );
            })
        );

    const callsUsable$ = (whileConnecting: boolean): Observable<boolean> =>
        http === undefined
            ? of(false)
            : http.connection.state$.pipe(
                  map(({ node }) => SERVING_NODES.includes(node) || (whileConnecting && node === 'connecting')),
                  distinctUntilChanged()
              );

    // Either websocket graph's machine; only its node is read.
    const websocketConnection: RunningMachine | undefined = websocket?.connection;
    const websocketServes$: Observable<boolean> =
        websocketConnection === undefined
            ? of(false)
            : websocketConnection.state$.pipe(
                  map(({ node }) => SERVING_NODES.includes(node)),
                  distinctUntilChanged()
              );

    /**
     * One subscription on the websocket, through the pool of the URL it
     * connects to on the subscriber's behalf: whether it has a seat, the node
     * accepting it each time it is made, then each notification. It is asked
     * again of the next URL's pool when the websocket moves on.
     */
    const seatedSubscription$ = <T>(
        subscription: JsonRpcSubscription,
        subscriber: RunningMachine,
        support: ApiMethodTransportSupport
    ): Observable<SeatedSubscriptionEvent<T>> =>
        websocket === undefined
            ? throwError(() => new ConnectionNotReadyError([{ transport: 'solana.websocket', notConfigured: true }]))
            : websocket.socket.url$.pipe(
                  switchMap((url) =>
                      websocket
                          .clientOf(url, subscriber)
                          .subscription$<T>(subscription, seatPriorityOf(support, 'websocket'))
                          .pipe(catchError((error: unknown) => (releasedAsTheChannelMovedOn(error) ? EMPTY : throwError(() => error))))
                  )
              );

    const chain = {
        /** Its transports as the app configured them: Solana's fixed order per kind of request, and which it provided. */
        configuredTransports,
        http: {
            connection: http?.connection,
            /** http's checks, each one shown as it happens. */
            connectionProbe: http?.connectionProbe,
            /** Each second's count of the requests through http's grants, and the rate after it. */
            load$: http?.load$,
            close: () => http?.close(),
        },
        websocket: {
            connection: websocket?.connection,
            /** The websocket's checks, each one shown as it happens. */
            connectionProbe: websocket?.connectionProbe,
            socket: websocket?.socket,
            /** Each second's measurements of the seat pool of the URL the websocket connects to. */
            metrics$: websocket?.metrics$,
            /** The `only` subscriptions that endpoint will not carry, as they change. */
            warnings$: websocket?.warnings$,
            close: () => websocket?.socket.complete(),
        },
        /**
         * The user's Solana wallet, when the app configured one: the wallet machine, with `chooseWallet(name)`,
         * `disconnect()`, `accountShare`, `connection$` (its connection, with `connectionProbe` and `load$`) and
         * `stop()`; and `ready$(subscriber)`, a sending signer over the shared account while its connection serves.
         */
        wallet:
            wallet &&
            Object.assign(wallet.wallet, {
                ready$: readyOf<TransactionSendingSigner>(
                    'solana.wallet',
                    { state$: walletState$(wallet.wallet), current: wallet.current },
                    SERVING_NODES
                ),
            }),
    };
    // The wallet signs and sends while its connection serves (`overwhelmed` still takes sends, at the rate its grants
    // allow) and it shares an account on the cluster's chain.
    const walletUsable$: Observable<boolean> =
        wallet === undefined
            ? of(false)
            : combineLatest([
                  walletState$(wallet.wallet).pipe(map((state) => isNode('ready')(state) || isNode('overwhelmed')(state))),
                  // With no wallet in use there is no account; with one, its account says.
                  wallet.wallet.state$.pipe(
                      switchMap((state) =>
                          isNode('walletInUse')(state) ? state.data.account$.pipe(map((account) => account !== undefined)) : of(false)
                      )
                  ),
              ]).pipe(
                  map(([serves, accountShared]) => serves && accountShared),
                  distinctUntilChanged()
              );
    solanaInternals.set(chain, { forSolana$, callsUsable$, walletUsable$, websocketServes$, seatedSubscription$, pollIntervalMs });
    return chain;
}

/** The Solana chain: http, the websocket and the wallet, each with its machine and `close()`. */
export type Solana = ReturnType<typeof solanaChain>;

/**
 * The Ethereum and Solana chains of `createConnections`, each with its clock
 * (`clock$`), that a reading or sending machine goes through. The machines
 * are coupled to the transports' machines through their running instances'
 * `state$`, as the heater and the room are coupled through shared streams,
 * not through graph `deps`: a graph's deps must be implemented at definition
 * time, and each transport's machine is implemented per instance around its
 * own endpoints.
 */
export interface ChainConnections {
    ethereum: Ethereum & { clock$: Observable<ChainClock> };
    solana: Solana & { clock$: Observable<ChainClock> };
}

/** What the sdk's own functions reach a Solana chain object through; not on the object. */
interface SolanaInternals {
    forSolana$<T>(subscriber: RunningMachine, op: (rpc: SolanaRpc) => Observable<T>): Observable<T>;
    callsUsable$(whileConnecting: boolean): Observable<boolean>;
    walletUsable$: Observable<boolean>;
    websocketServes$: Observable<boolean>;
    seatedSubscription$<T>(
        subscription: JsonRpcSubscription,
        subscriber: RunningMachine,
        support: ApiMethodTransportSupport
    ): Observable<SeatedSubscriptionEvent<T>>;
    pollIntervalMs: number;
}

/** Each Solana chain object's internals. */
const solanaInternals = new WeakMap<object, SolanaInternals>();

/**
 * A Solana chain object's internals.
 *
 * @param solana A Solana chain object made by `solanaChain`.
 * @returns Its internals.
 */
function solanaInternalsOf(solana: Solana): SolanaInternals {
    const found = solanaInternals.get(solana);
    if (found === undefined) throw new Error('Not a Solana chain made by createConnections.');
    return found;
}

/**
 * Runs `op` on the Solana RPC while http serves requests (`ready`,
 * `overwhelmed`), its requests on the subscriber's turns; a request that
 * failed to reach a healthy node tells http, which checks itself again, and
 * errors with `ConnectionNotReadyError` as an unanswered request.
 * Unsubscribing cancels it.
 *
 * @param solana The Solana chain.
 * @param subscriber The machine the requests are for.
 * @param op The read, given the RPC.
 * @returns What `op` emits.
 */
export function forSolana$<T>(
    solana: Solana,
    subscriber: RunningMachine,
    op: (rpc: SolanaRpc) => Observable<T>
): Observable<T> {
    return solanaInternalsOf(solana).forSolana$(subscriber, op);
}

/**
 * Whether Solana's http can serve a read, as it changes; the reading
 * machines gate on it.
 *
 * @param solana The Solana chain.
 * @param whileConnecting Count it re-checking itself as usable.
 * @returns `true` while a read could be made.
 */
export function solanaCallsUsable$(solana: Solana, whileConnecting = false): Observable<boolean> {
    return solanaInternals.get(solana)?.callsUsable$(whileConnecting) ?? of(false);
}

/**
 * Whether the user's Solana wallet can sign and send, as it changes: while
 * it is `ready`; never without a wallet.
 *
 * @param solana The Solana chain.
 * @returns `true` while it can.
 */
export function solanaWalletUsable$(solana: Solana): Observable<boolean> {
    return solanaInternals.get(solana)?.walletUsable$ ?? of(false);
}

/**
 * What one API method's Solana trigger subscribes through: the Solana
 * changes machine's websocket, when its transport support lets it take
 * pushes there. Called on construction of the API method, so a support the
 * configuration cannot serve is refused there.
 *
 * @param solana The Solana chain.
 * @param support The API method's transport support.
 * @returns
 *   - `subscribable$`: whether the websocket serves the trigger, as it changes; never when the support rules it out.
 *   - `seatedSubscription$(subscription, subscriber)`: one subscription on it through its pool: whether it has a
 *     seat, the node accepting it, then each notification.
 *   - `pollIntervalMs`: how often to poll while it does not serve.
 * @throws As `providedSubscriptionTransports`, when the configuration cannot serve the support.
 */
export function solanaSubscriptionsOf(solana: Solana, support: ApiMethodTransportSupport = 'any') {
    const { websocketServes$, seatedSubscription$, pollIntervalMs } = solanaInternalsOf(solana);
    const { order, provided } = solana.configuredTransports;
    const subscribes = providedSubscriptionTransports(support, order.subscriptions, provided, ['websocket'], 'solana').includes('websocket');
    return {
        /** Whether the trigger subscribes on the websocket at all; when not, it asks the websocket's pool for no seat. */
        subscribes,
        subscribable$: subscribes ? websocketServes$ : NEVER.pipe(startWith(false)),
        seatedSubscription$: <T>(subscription: JsonRpcSubscription, subscriber: RunningMachine) =>
            seatedSubscription$<T>(subscription, subscriber, support),
        pollIntervalMs,
    };
}

/** A Solana websocket: its URL, and the chain it is on (`genesisHash`), which a Solana websocket cannot be asked. */
export interface SolanaWebsocketOptions {
    url: string;
    genesisHash: string;
}

/** An Ethereum websocket: its URL. */
export interface EthereumWebsocketOptions {
    url: string;
}

/**
 * Options for `createConnections`: which transports the app has, and settings for all of them. An http or websocket
 * transport takes a list of providers: each attempt to connect goes to the next one after a failed attempt, the list
 * wrapping round.
 */
export interface ConnectionsOptions {
    ethereum: {
        expectedChainId: bigint;
        order?: EthereumOrder;
        /** How often its chain changes machines poll while no transport can subscribe, in ms (default: 12000). */
        pollIntervalMs?: number;
    } & (
        | { http: { rpcUrls: string[] }; websocket?: EthereumWebsocketOptions[]; wallet?: true }
        | { http?: { rpcUrls: string[] }; websocket: EthereumWebsocketOptions[]; wallet?: true }
        | { http?: { rpcUrls: string[] }; websocket?: EthereumWebsocketOptions[]; wallet: true }
    );
    solana:
        | {
              cluster: SolanaCluster;
              http?: { rpcUrls: string[] };
              websocket?: SolanaWebsocketOptions[];
              wallet?: true;
              /** How often its chain changes machines poll while the websocket does not serve, in ms (default: 5000). */
              pollIntervalMs?: number;
          }
        | ({ expectedGenesisHash: string; wallet?: true; pollIntervalMs?: number } & (
              | { http: { rpcUrls: string[] }; websocket?: SolanaWebsocketOptions[] }
              | { http?: { rpcUrls: string[] }; websocket: SolanaWebsocketOptions[] }
          ));
    nori?: { websocket?: { url: string } };
    healthChecks?: { intervalMs?: number; timeoutMs?: number };
    requests?: { timeoutMs?: number };
    retries?: { initialDelayMs?: number; maxDelayMs?: number; maxAttempts?: number };
    network?: NetworkOptions;
    WebSocketCtor?: new (url: string, protocols?: string | string[]) => WebSocket;
    /** Where wallets announce themselves (EIP-6963 and the Wallet Standard); the window by default. */
    walletEvents?: EventTarget;
}

/**
 * Opens every transport the app names, each with its machine, all
 * following one network machine: Ethereum's http, websocket and wallet as
 * configured; Solana's http and websocket (the cluster's public ones by
 * default); Nori's websocket. Health
 * checks and retries are set once for all of them. `createConnections`
 * opens one of these per set of options and shares it.
 *
 * The network machine is driven by the network's probe
 * (`network.connectionProbe`): the union of the fallback loop's probe (the
 * test endpoints) and every connection's probe, filled in once the
 * transports exist. Every websocket and the wallet take the network's probe,
 * which their pools wait on to tell an endpoint cutting a session from the
 * internet going down.
 *
 * @param options The transports and their settings.
 * @returns `network`, `ethereum`, `solana`, `nori`, and `close()` for everything.
 */
function openConnections(options: ConnectionsOptions) {
    // The network's probe is the union of the fallback loop's probe and every connection's. Its members are passed in
    // once the transports exist, and the network machine is driven by it.
    const testEndpointsProbe = createTestEndpointsConnectionProbeMachine(options.network);
    const probeMembers$ = new ReplaySubject<readonly ConnectionProbeMachine[]>(1);
    const networkConnectionProbe = createNetworkConnectionProbeMachine(probeMembers$, options.network?.probeIntervalMs ?? 15_000);
    const network = createNetworkMachine(networkConnectionProbe);
    const timings: HealthCheckTimings = {
        healthCheckIntervalMs: options.healthChecks?.intervalMs,
        healthCheckTimeoutMs: options.healthChecks?.timeoutMs,
        requestTimeoutMs: options.requests?.timeoutMs,
        retryBackoff: {
            initialDelayMs: options.retries?.initialDelayMs,
            maxDelayMs: options.retries?.maxDelayMs,
        },
    };
    const websocketSettings = {
        ...timings,
        maxFailedAttempts: options.retries?.maxAttempts,
        // Left out when not given: rxjs's webSocket only falls back to the global WebSocket for a missing key.
        ...(options.WebSocketCtor && { WebSocketCtor: options.WebSocketCtor }),
    };
    const { expectedChainId } = options.ethereum;

    // Each chain's one clock, as a stream: it emits the running clock, errors with its factory's refusal when the
    // chain cannot be sampled (`TransportsNotProvidedError`), and completes when the clock is closed. Each clock reads
    // through the chains, so it is started once they exist. Each chain's websocket and wallet pools measure their
    // subscriptions' lag against the slot or block the chain's clock places it at, while the clock is `tracking`; a
    // chain whose clock was refused has no lag measured.
    const ethereumClock$ = new ReplaySubject<ChainClock>(1);
    const solanaClock$ = new ReplaySubject<ChainClock>(1);
    const trackedPositionOf$ = (clock$: Observable<ChainClock>): Observable<bigint> =>
        clock$.pipe(
            catchError((refused: unknown) => (refused instanceof TransportsNotProvidedError ? NEVER : throwError(() => refused))),
            switchMap((clock) => chainPositionEstimateOf$(clock)),
            filter(({ trusted }) => trusted),
            map(({ position }) => BigInt(position))
        );

    const ethereumHttpTransport =
        options.ethereum.http && ethereumHttp({ expectedChainId, rpcUrls: options.ethereum.http.rpcUrls, ...timings }, network);
    const ethereumWs =
        options.ethereum.websocket &&
        ethereumWebsocket(
            {
                url: options.ethereum.websocket[0].url,
                urls: options.ethereum.websocket.map(({ url }) => url),
                ...websocketSettings,
            },
            network,
            networkConnectionProbe,
            expectedChainId,
            trackedPositionOf$(ethereumClock$)
        );
    const ethereumWalletTransport =
        options.ethereum.wallet &&
        ethereumWallet(
            { expectedChainId, ...timings, ...(options.walletEvents && { walletEvents: options.walletEvents }) },
            network,
            networkConnectionProbe,
            trackedPositionOf$(ethereumClock$)
        );
    const ethereum = ethereumChain(
        { http: ethereumHttpTransport, websocket: ethereumWs, wallet: ethereumWalletTransport },
        options.ethereum.order,
        options.ethereum.pollIntervalMs
    );

    const solanaOptions = options.solana;
    // Each Solana transport is the app's own, or with a cluster its public one; without a cluster, only what the app
    // configured. The websocket's URL and chain are never taken from http.
    const solanaHttpTransport =
        'cluster' in solanaOptions
            ? solanaHttp({ cluster: solanaOptions.cluster, rpcUrls: solanaOptions.http?.rpcUrls, ...timings }, network)
            : solanaOptions.http &&
              solanaHttp({ expectedGenesisHash: solanaOptions.expectedGenesisHash, rpcUrls: solanaOptions.http.rpcUrls, ...timings }, network);
    // Every websocket given is on the Solana chain (`checkConnectionsOptions`), so the first one's genesis hash is all of theirs.
    const solanaWebsocketOptions =
        'cluster' in solanaOptions ? (solanaOptions.websocket ?? [PUBLIC_SOLANA_WEBSOCKETS[solanaOptions.cluster]]) : solanaOptions.websocket;
    const solanaWs =
        solanaWebsocketOptions &&
        solanaWebsocket(
            { url: solanaWebsocketOptions[0].url, urls: solanaWebsocketOptions.map(({ url }) => url), ...websocketSettings },
            network,
            networkConnectionProbe,
            solanaWebsocketOptions[0].genesisHash,
            trackedPositionOf$(solanaClock$)
        );
    // The wallet signs and sends on the cluster's chain: its genesis hash, as http's and the websocket's.
    const solanaWalletTransport =
        solanaOptions.wallet &&
        solanaWallet(
            {
                expectedGenesisHash:
                    'cluster' in solanaOptions
                        ? PUBLIC_SOLANA_CLUSTERS[solanaOptions.cluster].genesisHash
                        : solanaOptions.expectedGenesisHash,
                ...timings,
                ...(options.walletEvents && { walletEvents: options.walletEvents }),
            },
            network
        );
    const solana = solanaChain(
        {
            http: solanaHttpTransport,
            websocket: solanaWs,
            wallet: solanaWalletTransport,
        },
        solanaOptions.pollIntervalMs
    );
    const chains = {
        ethereum: Object.assign(ethereum, {
            /**
             * Ethereum's one clock: which block its head is at on our clock. It emits the running clock, errors with
             * its factory's refusal when Ethereum cannot be sampled (`createEthereumClockMachine`), and completes when
             * the connections close.
             */
            clock$: ethereumClock$.asObservable(),
        }),
        solana: Object.assign(solana, {
            /**
             * Solana's one clock: which finalized slot it is at on our clock. It emits the running clock, errors with
             * its factory's refusal when Solana cannot be sampled (`createSolanaClockMachine`), and completes when
             * the connections close.
             */
            clock$: solanaClock$.asObservable(),
        }),
    };

    // Each chain's clock, started into its stream; its factory's refusal is the stream's error. Each start gives back
    // what completes that stream, stopping the clock's sampling with it.
    const startClock = (clock$: ReplaySubject<ChainClock>, start: () => ChainClock): (() => void) => {
        try {
            const clock = start();
            clock$.next(clock);
            return () => {
                clock.stop();
                clock$.complete();
            };
        } catch (refused) {
            clock$.error(refused);
            return () => undefined;
        }
    };
    const completeEthereumClock = startClock(ethereumClock$, () => createEthereumClockMachine(chains));
    const completeSolanaClock = startClock(solanaClock$, () => createSolanaClockMachine(chains));

    const noriWs = noriWebsocket({ ...websocketSettings, url: options.nori?.websocket?.url }, network, networkConnectionProbe);
    // Everything read from Nori's websocket is started once here and shared:
    // one socket, so one server's view, for the whole app.
    const nori = {
        websocket: Object.assign(noriWs, { close: () => noriWs.socket.complete() }),
        /** The pipeline's transitions and the stage it is at, kept following until `close()`. */
        transitions: startNoriBridgeInfraTransitions(noriWs),
        /** The bridge's state (`state.bridge`), stamped as it arrives. */
        bridgeState$: arrived(bridgeStateTopic$(noriWs)),
        /** Ethereum's finalized block and slot (`state.eth`), stamped as they arrive. */
        finality$: arrived(ethStateTopic$(noriWs)),
    };

    // Every connection's probe joins the network's, with the fallback loop's. A wallet's starts with its connection,
    // at its first wallet in use, and joins then.
    const probeMembers = [
        testEndpointsProbe,
        ethereumHttpTransport?.connectionProbe,
        ethereumWs?.connectionProbe,
        solanaHttpTransport?.connectionProbe,
        solanaWs?.connectionProbe,
        noriWs.connectionProbe,
    ].filter((probe) => probe !== undefined);
    const walletProbe$ = (probe$: Observable<ConnectionProbeMachine> | undefined): Observable<ConnectionProbeMachine | undefined> =>
        (probe$ ?? EMPTY).pipe(startWith(undefined));
    combineLatest([
        walletProbe$(ethereumWalletTransport?.wallet.connection$.pipe(map(({ connectionProbe }) => connectionProbe))),
        walletProbe$(solanaWalletTransport?.wallet.connection$.pipe(map(({ connectionProbe }) => connectionProbe))),
    ])
        .pipe(map((walletProbes) => [...probeMembers, ...walletProbes.filter((probe) => probe !== undefined)]))
        .subscribe(probeMembers$);

    return {
        network: {
            connection: network,
            /** The network's checks, each one shown as it happens: the union of every connection's probe and the fallback loop's. */
            connectionProbe: networkConnectionProbe,
        },
        ethereum: chains.ethereum,
        solana: chains.solana,
        nori,
        close: () => {
            completeEthereumClock();
            completeSolanaClock();
            ethereum.http.close();
            ethereum.websocket.close();
            ethereum.wallet?.stop();
            solana.http.close();
            solana.websocket.close();
            solana.wallet?.stop();
            nori.transitions.close();
            nori.websocket.close();
            network.stop();
            networkConnectionProbe.stop();
            testEndpointsProbe.stop();
        },
    };
}

/** Each open set of connections, by its options' key, and how many callers hold it. */
const openByKey = new Map<string, { connections: ReturnType<typeof openConnections>; holders: number }>();

/** An id per function or event target in the options (the WebSocket constructor, `walletEvents`), so different ones give different keys. */
const objectIds = new WeakMap<object, number>();
let nextObjectId = 0;

/**
 * The key of a set of options: the same options give the same key.
 *
 * @param options The options.
 * @returns The key.
 */
const keyOf = (options: ConnectionsOptions): string =>
    JSON.stringify(options, (_key, value: unknown) => {
        if (typeof value === 'bigint') return `${value.toString()}n`;
        // A function or an event target is told apart by which one it is, not by its JSON.
        if (typeof value === 'function' || value instanceof EventTarget) {
            let id = objectIds.get(value);
            if (id === undefined) {
                id = nextObjectId++;
                objectIds.set(value, id);
            }
            return `object#${id.toString()}`;
        }
        return value;
    });

/**
 * The app's connections for `options`: one set per set of options, shared
 * by every caller. Every call with the same options gets the same
 * transports, machines and Nori websocket, so nothing opens a second
 * socket; each socket can land on a different one of Nori's websocket
 * servers, whose cached state can differ. The set opens on the first call
 * and closes once every caller has called its own `close()`.
 *
 * @param options The transports and their settings.
 * @returns `network`, `ethereum`, `solana`, `nori`, and this caller's `close()`.
 * @throws {ConnectionsOptionsError} When any setting is missing, malformed, or contradicts another.
 */
export function createConnections(options: ConnectionsOptions) {
    checkConnectionsOptions(options);
    const key = keyOf(options);
    let shared = openByKey.get(key);
    if (shared === undefined) {
        shared = { connections: openConnections(options), holders: 0 };
        openByKey.set(key, shared);
    }
    shared.holders++;
    const held = shared;
    let released = false;
    return {
        ...held.connections,
        close: () => {
            if (released) return;
            released = true;
            held.holders--;
            if (held.holders > 0) return;
            openByKey.delete(key);
            held.connections.close();
        },
    };
}

/** Everything `createConnections` opens. */
export type Connections = ReturnType<typeof createConnections>;

/** Nori: its websocket. */
export type Nori = Connections['nori'];

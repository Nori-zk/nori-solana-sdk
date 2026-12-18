import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { type RunningMachine } from '@yaw-rx/ystate';
import { isError } from 'ethers';
import {
    catchError,
    defer,
    distinctUntilChanged,
    EMPTY,
    map,
    merge,
    type Observable,
    of,
    ReplaySubject,
    startWith,
    switchMap,
    takeUntil,
    throwError,
} from 'rxjs';
import { type ChainClockGraph } from '../../chains/chainClock2.js';
import { type ChainClock, trackedPosition$ } from '../../chains/chainClock.impl2.js';
import { createEthereumClockMachine } from '../../chains/ethereumClock.impl2.js';
import {
    type ApiMethodTransportSupport,
    type ConfiguredTransports,
    type ConfigurersOrder,
    type ConfigurersOrderGiven,
    providedSubscriptionTransports,
    providedTransportsFor,
    type ProvidedTransports,
    REQUEST_TRANSPORTS,
    type RequestTransport,
    SUBSCRIPTION_TRANSPORTS,
    type SubscriptionTransport,
} from '../connection/apiMethodTransportSupport2.js';
import { ConnectionNotReadyError } from '../connection/connectionNotReady2.js';
import {
    type BlockchainConnector,
    type ConnectorEnvironment,
    type ConnectorTransports,
    type ConnectorWithReads,
    type ConnectorWithTransports,
    type GivenChainTransports,
    orderFor,
    releasedAsTheChannelMovedOn,
    runInOrder$,
    usableInOrder$,
} from '../connection/connections2.js';
import { resolveHealthCheckTimings } from '../connection/healthCheckTimings2.js';
import { type ConnectionProbeMachine } from '../connection/probe/connectionProbe.impl2.js';
import { RequestNotSentError } from '../connection/transport/http/grants2.js';
import { type HttpConnectionState } from '../connection/transport/http/httpConnection2.js';
import { type PushDecode, type SeatedSubscriptionEvent, type SeatPriority } from '../connection/transport/websocket/seatPool2.js';
import { type WebSocketConnectionWithWrongNetworkState } from '../connection/transport/websocket/websocketConnection2.js';
import { requestErrorCode } from './eip1193.js';
import { EthRpcTransportError } from './errors.js';
import { type EthereumChanges, ethereumChanges } from './ethereumChanges.impl2.js';
import { ethereumHttp, type EthereumHttp } from './transport/http2.js';
import { ethereumWebsocket, type EthereumWebsocket } from './transport/websocket2.js';
import { ethereumWallet, type EthereumWallet } from './transport/wallet/ethereumWallet.impl2.js';
import { type EthereumWalletState } from './transport/wallet/ethereumWallet2.js';
import { type EthereumWalletConnectionState } from './transport/wallet/ethereumWalletConnection2.js';

/** The kinds of request Ethereum's reads have. */
export type EthereumReadKind = 'calls' | 'logs';

/** The kinds of request Ethereum has: its reads, and its subscriptions. */
export type EthereumRequestKind = EthereumReadKind | 'subscriptions';

/** The client a read of each of Ethereum's kinds is given: the ethers client, for calls and for logs. */
export interface EthereumReadClients {
    calls: EthereumProvider;
    logs: EthereumProvider;
}

/** The transports the Ethereum connector can have, each the transport its module opens. */
export interface EthereumTransportSlots {
    http: EthereumHttp;
    websocket: EthereumWebsocket;
    wallet: EthereumWallet;
}

/** The slots that can serve each kind of Ethereum's reads: every one, for calls and for logs. */
export interface EthereumReadSlots {
    calls: RequestTransport;
    logs: RequestTransport;
}

/** A state of one of Ethereum's transports, as being usable is concerned: its connection's, or the wallet machine's before its connection starts. */
export type EthereumTransportState = HttpConnectionState | WebSocketConnectionWithWrongNetworkState | EthereumWalletConnectionState | EthereumWalletState;

/** The nodes Ethereum's transports serve requests in, as nodes of their graphs. */
const SERVING_NODES: readonly EthereumTransportState['node'][] = ['ready', 'overwhelmed'];

/**
 * What the app gives the Ethereum connector besides its transports.
 *
 * @template TTransports The transports the app gave it, by slot: its order names only those.
 * @template TOrder The configurer's order, as given: it names every kind of request several of those transports can
 *   serve.
 */
export interface EthereumConnectorSettings<
    TTransports extends Partial<EthereumTransportSlots>,
    TOrder extends ConfigurersOrder<EthereumRequestKind, Extract<keyof TTransports, RequestTransport>>,
> {
    /** The configurer's order per kind of request; a kind left out goes through the one transport that can serve it. */
    order: ConfigurersOrderGiven<TOrder, EthereumRequestKind, Extract<keyof TTransports, RequestTransport>>;
    /** How often a changes machine polls while no transport can subscribe, in ms (default: 5000). */
    pollIntervalMs?: number;
}

/**
 * The Ethereum connector: its transports, each in its slot; its reads of each kind, which go through those
 * transports in the configurer's order with an API method's transport support applied; its clock; and its changes.
 *
 * @template TTransports The transports the app gave it, by slot.
 */
export interface EthereumConnector<TTransports extends Partial<EthereumTransportSlots>>
    extends BlockchainConnector<
            EthereumReadKind,
            EthereumReadClients,
            RequestTransport,
            typeof ChainClockGraph.nodes,
            typeof ChainClockGraph.edges,
            ChainClock,
            EthereumChanges
        >,
        ConnectorWithTransports<TTransports> {}

/**
 * Whether a request was never sent, as is or as ethers wraps it: its
 * connection moved on from the endpoint, or closed, while it waited.
 *
 * @param error A failure.
 * @returns `true` when it was never sent.
 */
function notSent(error: unknown): boolean {
    const inner = typeof error === 'object' && error !== null && 'error' in error ? error.error : undefined;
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
    const inner = typeof error === 'object' && error !== null && 'error' in error ? error.error : undefined;
    if (error instanceof EthRpcTransportError || notSent(error)) return true;
    if (isError(error, 'NETWORK_ERROR') || isError(error, 'TIMEOUT') || isError(error, 'SERVER_ERROR')) return true;
    return [requestErrorCode(error), requestErrorCode(inner)].some((code) => code === 4900 || code === 4901);
}

/**
 * A wallet's states, as far as being usable is concerned: the wallet
 * machine's own node (`lookingForWallets`, `noWalletFound`,
 * `choosingWallet`) until its connection starts, at the first wallet in use,
 * and the connection's nodes from then on.
 *
 * @param wallet The Ethereum wallet transport.
 * @returns Its states.
 */
function walletState$(wallet: EthereumWallet): Observable<EthereumWalletState | EthereumWalletConnectionState> {
    return merge(
        wallet.wallet.state$.pipe(takeUntil(wallet.connection$)),
        wallet.connection$.pipe(switchMap((connection) => connection.state$))
    );
}

/**
 * The Ethereum connector over the transports the app gave it: each transport in its slot, only when the app gave
 * it; its reads of each kind, which go through those transports in the configurer's order with an API method's
 * transport support applied; its clock, sampled through those reads; its changes, subscribed through its websocket
 * or wallet and polled at its clock's block; and its connections' probes.
 *
 * @param transports The transports the app gave it, each opened by its module over what every connector shares: at
 *   least one, only in Ethereum's slots, and all expecting one chain.
 * @param settings The configurer's order per kind of request, naming only the transports given and every kind several
 *   of them can serve, and how often its changes poll.
 * @returns The connector: the transports as given, `read$` and `readable$`, `clock$`, `changes`,
 *   `connectionProbes$`, and `stop()`, which stops the clock, then every transport.
 */
export function ethereumConnector<
    TTransports extends Partial<EthereumTransportSlots>,
    TOrder extends ConfigurersOrder<EthereumRequestKind, Extract<keyof TTransports, RequestTransport>>,
>(
    transports: GivenChainTransports<EthereumTransportSlots, EthereumReadSlots, TTransports>,
    settings: EthereumConnectorSettings<TTransports, TOrder>
): EthereumConnector<TTransports> {
    const { http, websocket, wallet } = transports;
    const provided: ProvidedTransports<RequestTransport> = {
        http: http !== undefined,
        websocket: websocket !== undefined,
        wallet: wallet !== undefined,
    };
    const configured = (transport: RequestTransport) => provided[transport] === true;
    const configuredTransports: ConfiguredTransports<'ethereum', EthereumRequestKind, RequestTransport> = {
        connector: 'ethereum',
        order: {
            calls: orderFor('ethereum', 'calls', settings.order.calls, REQUEST_TRANSPORTS, configured),
            logs: orderFor('ethereum', 'logs', settings.order.logs, REQUEST_TRANSPORTS, configured),
            subscriptions: orderFor('ethereum', 'subscriptions', settings.order.subscriptions, SUBSCRIPTION_TRANSPORTS, configured),
        },
        orderIsTheConfigurers: true,
        provided,
    };

    /**
     * A transport's states, as far as being usable is concerned: its
     * connection machine's, or the wallet's.
     *
     * @param transport The transport.
     * @returns Its states, or `undefined` when it is not configured.
     */
    const transportState$ = (transport: RequestTransport): Observable<EthereumTransportState> | undefined => {
        if (transport === 'wallet') return wallet === undefined ? undefined : walletState$(wallet);
        if (transport === 'http') return http?.connection.state$;
        return websocket?.connection.state$;
    };

    const ethereumTransports: ConnectorTransports<'ethereum', RequestTransport, EthereumProvider, EthereumTransportState> = {
        connector: 'ethereum',
        state$: transportState$,
        servingNodes: SERVING_NODES,
        // The client of a transport for a tenant machine, each time it serves.
        client$: (transport, tenantMachine) => {
            if (transport === 'wallet') return wallet?.client$(tenantMachine);
            if (transport === 'http') return http?.client$(tenantMachine);
            return websocket?.client$(tenantMachine);
        },
        neverReachedNode,
    };

    // The probes of its connections: http's and the websocket's from the start, and the wallet's once its connection starts.
    const fixedProbes: readonly ConnectionProbeMachine[] = [http?.connectionProbe, websocket?.connectionProbe].filter((probe) => probe !== undefined);
    const connectionProbes$: Observable<readonly ConnectionProbeMachine[]> =
        wallet === undefined
            ? of(fixedProbes)
            : wallet.connection$.pipe(
                  map((connection): readonly ConnectionProbeMachine[] => [...fixedProbes, connection.connectionProbe]),
                  startWith(fixedProbes)
              );

    // Stops every transport.
    const stopTransports = (): void => {
        http?.stop();
        websocket?.stop();
        wallet?.stop();
    };

    const reads: ConnectorWithReads<EthereumReadKind, EthereumReadClients, RequestTransport> = {
        read$: <TKind extends EthereumReadKind, T>(
            kind: TKind,
            tenantMachine: RunningMachine,
            read: (client: EthereumReadClients[TKind]) => Observable<T>,
            support: ApiMethodTransportSupport<EthereumReadKind, RequestTransport>
        ): Observable<T> => runInOrder$(ethereumTransports, () => providedTransportsFor(support, configuredTransports, kind), tenantMachine, read),
        readable$: (
            kind: EthereumReadKind,
            whileConnecting: boolean,
            support: ApiMethodTransportSupport<EthereumReadKind, RequestTransport>
        ): Observable<boolean> =>
            defer(() => usableInOrder$(providedTransportsFor(support, configuredTransports, kind), transportState$, SERVING_NODES, whileConnecting)).pipe(
                map((usable) => usable.length > 0),
                // A support the configuration cannot serve was refused when its API method was constructed.
                catchError(() => of(false)),
                distinctUntilChanged()
            ),
        connectionProbes$,
        stop: stopTransports,
    };

    // Its clock, sampled through its reads.
    const clock = createEthereumClockMachine(reads);
    const clock$ = of(clock);

    /**
     * `eth_subscribe` on one transport, through that transport's pool on the tenant machine's behalf: whether it has a
     * seat, the node accepting it each time it is made, then each result. It is asked of the pool of the URL (the
     * websocket) or the wallet (the wallet) the transport serves now, and asked again of the next one when that
     * changes. It errors with `ConnectionNotReadyError` when the transport is not configured.
     */
    const seatedSubscription$ = <TPush>(
        transport: SubscriptionTransport,
        params: unknown[],
        decodePush: PushDecode<TPush>,
        priority: SeatPriority,
        tenantMachine: RunningMachine
    ): Observable<SeatedSubscriptionEvent<TPush>> => {
        if (transport === 'websocket' && websocket !== undefined)
            return websocket.rawClient$(tenantMachine).pipe(
                distinctUntilChanged(),
                switchMap((rawClient) =>
                    rawClient
                        .subscription$({ subscribeMethod: 'eth_subscribe', params, unsubscribeMethod: 'eth_unsubscribe' }, decodePush, priority)
                        .pipe(catchError((error: unknown) => (releasedAsTheChannelMovedOn(error) ? EMPTY : throwError(() => error))))
                )
            );
        if (transport === 'wallet' && wallet !== undefined)
            return wallet.subscriptions$(tenantMachine).pipe(
                switchMap((walletSubscriptions) =>
                    walletSubscriptions
                        .subscription$(params, decodePush, priority)
                        .pipe(catchError((error: unknown) => (releasedAsTheChannelMovedOn(error) ? EMPTY : throwError(() => error))))
                )
            );
        return throwError(() => new ConnectionNotReadyError([{ transport: `ethereum.${transport}`, notConfigured: true }]));
    };

    // Its changes: subscribed through its websocket or wallet, polled through its reads at its clock's block.
    const changes = ethereumChanges({
        reads,
        clock$,
        subscriptionTransports: (support) =>
            providedSubscriptionTransports(support, configuredTransports.order.subscriptions, provided, SUBSCRIPTION_TRANSPORTS, configuredTransports).flatMap(
                (transport) => SUBSCRIPTION_TRANSPORTS.filter((each) => each === transport)
            ),
        usableInOrder$: (inOrder) => usableInOrder$(inOrder, transportState$, SERVING_NODES, false),
        seatedSubscription$,
        pollIntervalMs: settings.pollIntervalMs ?? 5_000,
    });

    return {
        transports,
        read$: reads.read$,
        readable$: reads.readable$,
        clock$,
        changes,
        connectionProbes$,
        // The clock samples through the transports, so it stops before them.
        stop: () => {
            clock.stop();
            stopTransports();
        },
    } satisfies EthereumConnector<TTransports>;
}

/** An Ethereum websocket: its URL. */
export interface EthereumWebsocketOptions {
    url: string;
}

/** Ethereum's HTTP(S) RPC URLs, in the order the connection tries them. */
export interface EthereumHttpUrls {
    rpcUrls: string[];
}

/** What every set of Ethereum options has: the expected chain, and the configurer's order per kind of request. */
interface EthereumOptionsOfEverySet {
    /** The chain the proof request queue lives on. */
    expectedChainId: bigint;
    /** The configurer's order per kind of request; a kind left out goes through the one transport that can serve it. */
    order?: ConfigurersOrder<EthereumRequestKind, RequestTransport>;
}

/** Ethereum's options with its http. */
export interface EthereumOptionsWithHttp extends EthereumOptionsOfEverySet {
    http: EthereumHttpUrls;
    websocket?: EthereumWebsocketOptions[];
    wallet?: true;
}

/** Ethereum's options with its websocket. */
export interface EthereumOptionsWithWebsocket extends EthereumOptionsOfEverySet {
    http?: EthereumHttpUrls;
    websocket: EthereumWebsocketOptions[];
    wallet?: true;
}

/** Ethereum's options with the user's wallet. */
export interface EthereumOptionsWithWallet extends EthereumOptionsOfEverySet {
    http?: EthereumHttpUrls;
    websocket?: EthereumWebsocketOptions[];
    wallet: true;
}

/**
 * Which Ethereum transports the app has, at least one, and the configurer's order. A websocket takes a list of
 * endpoints: each attempt to connect goes to the next one after a failed attempt, the list wrapping round.
 */
export type EthereumOptions = EthereumOptionsWithHttp | EthereumOptionsWithWebsocket | EthereumOptionsWithWallet;

/**
 * Opens the Ethereum connector over every transport the app names, each opened over what every connector shares: its
 * http, its websocket and the user's wallet, as configured. Its websocket's and wallet's pools measure their
 * subscriptions' lag against the block the connector's clock places Ethereum at, while the clock is `tracking`: the
 * transports are opened before the connector that starts the clock, so they follow it once it is started.
 *
 * @param options The transports, the expected chain and the configurer's order.
 * @param environment What every connector shares.
 * @returns The connector, as `ethereumConnector` gives it; its changes poll at the health check interval.
 */
export function openEthereumConnector(options: EthereumOptions, environment: ConnectorEnvironment): EthereumConnector<Partial<EthereumTransportSlots>> {
    const { network, networkConnectionProbe, timings, websocketSettings, walletEvents } = environment;
    const { expectedChainId, websocket } = options;
    // The connector's clock, once it is started.
    const clock$ = new ReplaySubject<ChainClock>(1);
    const chainPosition$ = trackedPosition$(clock$);
    const transports: Partial<EthereumTransportSlots> = {
        ...(options.http && { http: ethereumHttp({ expectedChainId, rpcUrls: options.http.rpcUrls, ...timings }, network) }),
        ...(websocket && {
            websocket: ethereumWebsocket(
                { url: websocket[0].url, urls: websocket.map(({ url }) => url), ...websocketSettings },
                network,
                networkConnectionProbe,
                expectedChainId,
                chainPosition$
            ),
        }),
        ...(options.wallet && {
            wallet: ethereumWallet(
                { expectedChainId, ...timings, ...(walletEvents && { walletEvents }) },
                network,
                networkConnectionProbe,
                chainPosition$
            ),
        }),
    };
    const order: ConfigurersOrder<EthereumRequestKind, RequestTransport> = options.order ?? {};
    const connector = ethereumConnector(transports, { order, pollIntervalMs: resolveHealthCheckTimings(timings).healthCheckIntervalMs });
    connector.clock$.subscribe(clock$);
    return connector;
}

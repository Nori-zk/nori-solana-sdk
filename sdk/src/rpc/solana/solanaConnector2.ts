import { type RunningMachine } from '@yaw-rx/ystate';
import { catchError, defer, distinctUntilChanged, EMPTY, map, type Observable, of, ReplaySubject, startWith, switchMap, throwError } from 'rxjs';
import { type ChainClockGraph } from '../../chains/chainClock2.js';
import { type ChainClock, trackedPosition$ } from '../../chains/chainClock.impl2.js';
import { createSolanaClockMachine } from '../../chains/solanaClock.impl2.js';
import {
    type ApiMethodTransportSupport,
    type ConfiguredTransports,
    providedSubscriptionTransports,
    providedTransportsFor,
    SUBSCRIPTION_TRANSPORTS,
} from '../connection/apiMethodTransportSupport2.js';
import { ConnectionNotReadyError } from '../connection/connectionNotReady2.js';
import {
    type BlockchainConnector,
    type ConnectorEnvironment,
    type ConnectorTransports,
    type ConnectorWithReads,
    type ConnectorWithTransports,
    type GivenChainTransports,
    releasedAsTheChannelMovedOn,
    runInOrder$,
    usableInOrder$,
} from '../connection/connections2.js';
import { resolveHealthCheckTimings } from '../connection/healthCheckTimings2.js';
import { type ConnectionProbeMachine } from '../connection/probe/connectionProbe.impl2.js';
import { RequestNotSentError } from '../connection/transport/http/grants2.js';
import { type JsonRpcSubscription } from '../connection/transport/websocket/jsonRpc2.js';
import { type PushDecode, type SeatedSubscriptionEvent, type SeatPriority } from '../connection/transport/websocket/seatPool2.js';
import { type WebSocketConnectionWithWrongNetworkState } from '../connection/transport/websocket/websocketConnection2.js';
import { SolanaRpcTransportError } from './errors.js';
import { type SolanaChanges, solanaChanges } from './solanaChanges.impl2.js';
import {
    PUBLIC_SOLANA_CLUSTERS,
    type SolanaCluster,
    solanaHttp,
    type SolanaHttp,
    type SolanaHttpConnectionState,
    type SolanaRpc,
} from './transport/http2.js';
import { solanaWallet, type SolanaWallet } from './transport/wallet/solanaWallet.impl2.js';
import { PUBLIC_SOLANA_WEBSOCKETS, solanaWebsocket, type SolanaWebsocket } from './transport/websocket2.js';

/** The kinds of request Solana's reads have. */
export type SolanaReadKind = 'calls' | 'logs';

/** The client a read of each of Solana's kinds is given: the kit client, for calls and for logs. */
export interface SolanaReadClients {
    calls: SolanaRpc;
    logs: SolanaRpc;
}

/**
 * The transports the Solana connector can have, each the transport its module opens: its http, which serves every
 * read, its websocket, which serves its subscriptions, and the user's wallet, which signs and sends.
 */
export interface SolanaTransportSlots {
    http: SolanaHttp;
    websocket: SolanaWebsocket;
    wallet: SolanaWallet;
}

/** The slots that can serve each kind of Solana's reads: http, for calls and for logs. */
export interface SolanaReadSlots {
    calls: 'http';
    logs: 'http';
}

/** What the app gives the Solana connector besides its transports. */
export interface SolanaConnectorSettings {
    /** How often a changes machine polls while the websocket cannot subscribe, in ms (default: 5000). */
    pollIntervalMs?: number;
}

/** The nodes Solana's http serves requests in, as nodes of its graph. */
const SERVING_NODES: readonly SolanaHttpConnectionState['node'][] = ['ready', 'overwhelmed'];

/** The nodes Solana's websocket serves subscriptions in, as nodes of its graph. */
const WEBSOCKET_SERVING_NODES: readonly WebSocketConnectionWithWrongNetworkState['node'][] = ['ready', 'overwhelmed'];

/**
 * The Solana connector: its transports, each in its slot; its reads of each kind, which go over its http; its clock;
 * and its changes.
 *
 * @template TTransports The transports the app gave it, by slot.
 */
export interface SolanaConnector<TTransports extends Partial<SolanaTransportSlots>>
    extends BlockchainConnector<
            SolanaReadKind,
            SolanaReadClients,
            'http',
            typeof ChainClockGraph.nodes,
            typeof ChainClockGraph.edges,
            ChainClock,
            SolanaChanges
        >,
        ConnectorWithTransports<TTransports> {}

/**
 * Whether a failure means a request never reached the node, rather than the node answering with an error: a request
 * that got no response, or one the grants never sent.
 *
 * @param error A failure.
 * @returns `true` when the node was never reached.
 */
const neverReachedNode = (error: unknown): boolean => error instanceof SolanaRpcTransportError || error instanceof RequestNotSentError;

/**
 * The Solana connector over the transports the app gave it: each transport in its slot, only when the app gave it;
 * its reads of each kind, which go over its http, Solana's fixed order, with an API method's transport support
 * applied; its clock, sampled through those reads; its changes, subscribed through its websocket and polled at its
 * clock's slot; and its connections' probes.
 *
 * @param transports The transports the app gave it, each opened by its module over what every connector shares: at
 *   least one, only in Solana's slots, with http for its reads, and all expecting one chain.
 * @param settings How often its changes poll.
 * @returns The connector: the transports as given, `read$` and `readable$`, `clock$`, `changes`,
 *   `connectionProbes$`, and `stop()`, which stops the clock, then every transport.
 */
export function solanaConnector<TTransports extends Partial<SolanaTransportSlots>>(
    transports: GivenChainTransports<SolanaTransportSlots, SolanaReadSlots, TTransports>,
    settings: SolanaConnectorSettings = {}
): SolanaConnector<TTransports> {
    const { http, websocket, wallet } = transports;
    // Solana's reads go over its http, and only there.
    const configuredTransports: ConfiguredTransports<'solana', SolanaReadKind, 'http'> = {
        connector: 'solana',
        order: { calls: ['http'], logs: ['http'] },
        orderIsTheConfigurers: false,
        provided: { http: http !== undefined },
    };
    // Solana's subscriptions go over its websocket, and only there.
    const subscriptionsConfigured: ConfiguredTransports<'solana', SolanaReadKind | 'subscriptions', 'http' | 'websocket'> = {
        connector: 'solana',
        order: { calls: ['http'], logs: ['http'], subscriptions: ['websocket'] },
        orderIsTheConfigurers: false,
        provided: { http: http !== undefined, websocket: websocket !== undefined },
    };

    const solanaTransports: ConnectorTransports<'solana', 'http', SolanaRpc, SolanaHttpConnectionState> = {
        connector: 'solana',
        state$: () => http?.connection.state$,
        servingNodes: SERVING_NODES,
        // The client of http for a tenant machine, each time it serves.
        client$: (_transport, tenantMachine) => http?.client$(tenantMachine),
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

    const reads: ConnectorWithReads<SolanaReadKind, SolanaReadClients, 'http'> = {
        read$: <TKind extends SolanaReadKind, T>(
            kind: TKind,
            tenantMachine: RunningMachine,
            read: (client: SolanaReadClients[TKind]) => Observable<T>,
            support: ApiMethodTransportSupport<SolanaReadKind, 'http'>
        ): Observable<T> => runInOrder$(solanaTransports, () => providedTransportsFor(support, configuredTransports, kind), tenantMachine, read),
        readable$: (kind: SolanaReadKind, whileConnecting: boolean, support: ApiMethodTransportSupport<SolanaReadKind, 'http'>): Observable<boolean> =>
            defer(() =>
                usableInOrder$(providedTransportsFor(support, configuredTransports, kind), solanaTransports.state$, SERVING_NODES, whileConnecting)
            ).pipe(
                map((usable) => usable.length > 0),
                // A support the configuration cannot serve was refused when its API method was constructed.
                catchError(() => of(false)),
                distinctUntilChanged()
            ),
        connectionProbes$,
        stop: stopTransports,
    };

    // Its clock, sampled through its reads.
    const clock = createSolanaClockMachine(reads);
    const clock$ = of(clock);

    /**
     * One subscription on the websocket, through the pool of the URL it connects to on the tenant machine's behalf:
     * whether it has a seat, the node accepting it each time it is made, then each push. It is asked again of the
     * next URL's pool when the websocket moves on. It errors with `ConnectionNotReadyError` when the app gave no
     * websocket.
     */
    const seatedSubscription$ = <TPush>(
        subscription: JsonRpcSubscription,
        decodePush: PushDecode<TPush>,
        priority: SeatPriority,
        tenantMachine: RunningMachine
    ): Observable<SeatedSubscriptionEvent<TPush>> =>
        websocket === undefined
            ? throwError(() => new ConnectionNotReadyError([{ transport: 'solana.websocket', notConfigured: true }]))
            : websocket.rawClient$(tenantMachine).pipe(
                  distinctUntilChanged(),
                  switchMap((rawClient) =>
                      rawClient
                          .subscription$(subscription, decodePush, priority)
                          .pipe(catchError((error: unknown) => (releasedAsTheChannelMovedOn(error) ? EMPTY : throwError(() => error))))
                  )
              );

    // Its changes: subscribed through its websocket, polled through its reads at its clock's slot.
    const changes = solanaChanges({
        reads,
        clock$,
        subscriptionTransports: (support) =>
            providedSubscriptionTransports(
                support,
                subscriptionsConfigured.order.subscriptions,
                subscriptionsConfigured.provided,
                SUBSCRIPTION_TRANSPORTS.filter((transport) => transport === 'websocket'),
                subscriptionsConfigured
            ).flatMap((transport) => SUBSCRIPTION_TRANSPORTS.filter((each) => each === transport)),
        usableInOrder$: (inOrder) => usableInOrder$(inOrder, () => websocket?.connection.state$, WEBSOCKET_SERVING_NODES, false),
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
    } satisfies SolanaConnector<TTransports>;
}

/** A Solana websocket: its URL, and the chain it is on (`genesisHash`), which a Solana websocket cannot be asked. */
export interface SolanaWebsocketOptions {
    url: string;
    genesisHash: string;
}

/** Solana's HTTP(S) RPC URLs, in the order the connection tries them. */
export interface SolanaHttpUrls {
    rpcUrls: string[];
}

/** Solana's options on a public cluster: its public endpoints unless the app gives its own. */
export interface SolanaOptionsOnPublicCluster {
    cluster: SolanaCluster;
    http?: SolanaHttpUrls;
    websocket?: SolanaWebsocketOptions[];
    wallet?: true;
}

/** Solana's options on any other cluster (e.g. a local validator), with its http. */
export interface SolanaOptionsWithHttp {
    expectedGenesisHash: string;
    http: SolanaHttpUrls;
    websocket?: SolanaWebsocketOptions[];
    wallet?: true;
}

/** Solana's options on any other cluster (e.g. a local validator), with its websocket. */
export interface SolanaOptionsWithWebsocket {
    expectedGenesisHash: string;
    http?: SolanaHttpUrls;
    websocket: SolanaWebsocketOptions[];
    wallet?: true;
}

/**
 * Which Solana cluster, and which transports the app has: on a public cluster, its public http and websocket unless
 * the app gives its own; on any other cluster, only what the app gives. A websocket takes a list of endpoints: each
 * attempt to connect goes to the next one after a failed attempt, the list wrapping round.
 */
export type SolanaOptions = SolanaOptionsOnPublicCluster | SolanaOptionsWithHttp | SolanaOptionsWithWebsocket;

/**
 * Opens the Solana connector over every transport the app names, each opened over what every connector shares: its
 * http and websocket (the cluster's public ones by default), and the user's wallet, which signs and sends on the
 * cluster's chain. The websocket's URL and chain are never taken from http. Its websocket's pool measures its
 * subscriptions' lag against the slot the connector's clock places Solana at, while the clock is `tracking`: the
 * transports are opened before the connector that starts the clock, so they follow it once it is started.
 *
 * @param options The cluster and the transports.
 * @param environment What every connector shares.
 * @returns The connector, as `solanaConnector` gives it; its changes poll at the health check interval.
 */
export function openSolanaConnector(options: SolanaOptions, environment: ConnectorEnvironment): SolanaConnector<Partial<SolanaTransportSlots>> {
    const { network, networkConnectionProbe, timings, websocketSettings, walletEvents } = environment;
    // The connector's clock, once it is started.
    const clock$ = new ReplaySubject<ChainClock>(1);
    const chainPosition$ = trackedPosition$(clock$);
    // Each transport is the app's own, or on a public cluster its public one; on any other cluster, only what the app
    // gave.
    const http =
        'cluster' in options
            ? solanaHttp({ cluster: options.cluster, rpcUrls: options.http?.rpcUrls, ...timings }, network)
            : options.http && solanaHttp({ expectedGenesisHash: options.expectedGenesisHash, rpcUrls: options.http.rpcUrls, ...timings }, network);
    // Every websocket given is on the Solana chain, so the first one's genesis hash is all of theirs.
    const websockets = 'cluster' in options ? (options.websocket ?? [PUBLIC_SOLANA_WEBSOCKETS[options.cluster]]) : options.websocket;
    // The wallet signs and sends on the cluster's chain: its genesis hash, as http's and the websocket's.
    const expectedGenesisHash = 'cluster' in options ? PUBLIC_SOLANA_CLUSTERS[options.cluster].genesisHash : options.expectedGenesisHash;
    const transports: Partial<SolanaTransportSlots> = {
        ...(http && { http }),
        ...(websockets && {
            websocket: solanaWebsocket(
                { url: websockets[0].url, urls: websockets.map(({ url }) => url), ...websocketSettings },
                network,
                networkConnectionProbe,
                websockets[0].genesisHash,
                chainPosition$
            ),
        }),
        ...(options.wallet && {
            wallet: solanaWallet({ expectedGenesisHash, ...timings, ...(walletEvents && { walletEvents }) }, network),
        }),
    };
    const connector = solanaConnector(transports, { pollIntervalMs: resolveHealthCheckTimings(timings).healthCheckIntervalMs });
    connector.clock$.subscribe(clock$);
    return connector;
}

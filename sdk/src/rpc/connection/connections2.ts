import { type EdgeDef, type NodeData, type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import { type RunningNode } from '@yaw-rx/ystate/selectors';
import {
    catchError,
    combineLatest,
    defer,
    distinctUntilChanged,
    map,
    NEVER,
    type Observable,
    of,
    ReplaySubject,
    startWith,
    switchMap,
    take,
    throwError,
} from 'rxjs';
import { messageOf } from '../../utils/messageOf.js';
import { type ApiMethodTransportSupport, type RequestTransport, type Several, type SubscriptionsKind } from './apiMethodTransportSupport2.js';
import { type ChainChangesGraph } from './chain/chainChanges2.js';
import { ConnectionNotReadyError, type TransportName, type TransportState } from './connectionNotReady2.js';
import { type HealthCheckTimings } from './healthCheckTimings2.js';
import { SeatPoolReleasedError } from './transport/websocket/seatPool2.js';
import { type TransportOnChain } from './transport/transport2.js';
import { createNetworkMachine, type NetworkMachine } from './network.impl2.js';
import { type ConnectionProbeMachine } from './probe/connectionProbe.impl2.js';
import { createNetworkConnectionProbeMachine } from './probe/probes/network/networkProbe.impl2.js';
import { createTestEndpointsConnectionProbeMachine, type NetworkOptions } from './probe/probes/network/testEndpointsProbe.impl2.js';

/** The settings every websocket shares: the timings, the attempts allowed, and the WebSocket constructor. */
export interface WebSocketSettings extends HealthCheckTimings {
    /** How many attempts may fail in a row before giving up (default: no limit). */
    maxFailedAttempts: number | undefined;
    /** The WebSocket constructor (default: the global WebSocket, when it is left out). */
    WebSocketCtor?: new (url: string, protocols?: string | string[]) => WebSocket;
}

/**
 * What every connector shares, given to each module as the connections open: the one network machine they all
 * follow, its probe, which their pools wait on to tell an endpoint cutting a session from the internet going down,
 * and the settings set once for all of them.
 */
export interface ConnectorEnvironment {
    /** The network machine every connection follows. */
    network: NetworkMachine;
    /** The network's probe: the union of the fallback loop's probe and every connection's. */
    networkConnectionProbe: ConnectionProbeMachine;
    /** The health check and retry timings, set once for all of them. */
    timings: HealthCheckTimings;
    /** The settings every websocket shares. */
    websocketSettings: WebSocketSettings;
    /** Where wallets announce themselves (default: the window, when it is `undefined`). */
    walletEvents: EventTarget | undefined;
}

/**
 * What every connector has, whatever its module: the probes of its connections, which join the network's, and how it
 * stops. A module's connector extends it with its own transports and capabilities.
 */
export interface Connector {
    /**
     * The probes of its connections, as they change: a transport's from when it opens, and a wallet's once its
     * connection starts, at its first wallet in use.
     */
    connectionProbes$: Observable<readonly ConnectionProbeMachine[]>;
    /** Stops every machine the connector owns. */
    stop: () => void;
}

/**
 * The kinds of request no transport given to a connector can serve.
 *
 * @template TKindSlots The slots that can serve each kind of request its reads have, by kind.
 * @template TTransports The transports given.
 */
export type KindsNotServed<TKindSlots, TTransports> = {
    [TKind in keyof TKindSlots]: [Extract<TKindSlots[TKind], keyof TTransports>] extends [never] ? TKind : never;
}[keyof TKindSlots];

/**
 * The transports given to a connector: only its module's slots, at least one of them, since a connector reaches what
 * it connects to only through its transports, and for each kind of request its reads have, one that can serve it.
 * Anything else is `never`, so a connector given no transport, a transport in no slot of its module, or no transport
 * for one of its kinds, does not compile.
 *
 * @template TSlots The transports its module can have, by slot.
 * @template TKindSlots The slots that can serve each kind of request its reads have, by kind.
 * @template TTransports The transports given.
 */
export type GivenTransports<TSlots, TKindSlots, TTransports> = keyof TTransports extends never
    ? never
    : Exclude<keyof TTransports, keyof TSlots> extends never
      ? [KindsNotServed<TKindSlots, TTransports>] extends [never]
          ? TTransports
          : never
      : never;

/**
 * The chains the transports given to a connector expect: each one's expected chain.
 *
 * @template TTransports The transports given.
 */
export type ExpectedChains<TTransports> = {
    [TSlot in keyof TTransports]: TTransports[TSlot] extends TransportOnChain<infer TChain extends string | bigint> ? TChain : never;
}[keyof TTransports];

/**
 * The transports given to a chain's connector: as `GivenTransports`, and all expecting one chain. Anything else is
 * `never`, so a connector given transports that expect different chains does not compile.
 *
 * @template TSlots The transports its module can have, by slot.
 * @template TKindSlots The slots that can serve each kind of request its reads have, by kind.
 * @template TTransports The transports given.
 */
export type GivenChainTransports<TSlots, TKindSlots, TTransports> = [Several<ExpectedChains<TTransports>>] extends [true]
    ? never
    : GivenTransports<TSlots, TKindSlots, TTransports>;

/**
 * A connector with its transports, each in its module's slot.
 *
 * @template TTransports The transports given, by slot.
 */
export interface ConnectorWithTransports<TTransports> extends Connector {
    transports: TTransports;
}

/**
 * A connector reads go through: one read of a kind of request on its transports, in its order for that kind with an
 * API method's transport support applied, the read given that kind's client of the transport it runs on, its requests
 * on the tenant machine's turns; and whether a kind of request can be served, as it changes.
 *
 * @template TRequestKind The kinds of request its reads have, its module's.
 * @template TClients The client a read of each kind is given.
 * @template TTransport The transports the connector was configured with.
 */
export interface ConnectorWithReads<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
> extends Connector {
    /** Runs one read of `kind`; with none of its transports usable, it errors with every transport's state (`ConnectionNotReadyError`). */
    read$: <TKind extends TRequestKind, T>(
        kind: TKind,
        tenantMachine: RunningMachine,
        read: (client: TClients[TKind]) => Observable<T>,
        support: ApiMethodTransportSupport<TRequestKind, TTransport>
    ) => Observable<T>;
    /** Whether any transport a read of `kind` goes through for `support` is usable, as it changes. */
    readable$: (kind: TRequestKind, whileConnecting: boolean, support: ApiMethodTransportSupport<TRequestKind, TTransport>) => Observable<boolean>;
}

/**
 * A connector with a clock: its one running clock machine, which says where its chain is with no request. A clock
 * samples its chain through the connector's reads, so a connector with a clock has reads.
 */
export interface ConnectorWithClock<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TClockNodes extends Record<string, NodeData>,
    TClockEdges extends Record<string, EdgeDef<TClockNodes>>,
    TClock extends RunningMachineSet<TClockNodes, TClockEdges>,
> extends ConnectorWithReads<TRequestKind, TClients, TTransport> {
    clock$: Observable<TClock>;
}

/**
 * Starting a connector's changes for one watch: one running chain changes machine, which subscribes through the
 * transports an API method's transport support allows for its subscriptions and polls through those it allows for its
 * reads (default: `any`). The `subscriptions` kind is the changes' own: only chain changes subscribe.
 *
 * @template TRequestKind The kinds of request the connector's reads have.
 * @template TTransport The transports the connector was configured with.
 */
export type Changes<TRequestKind extends string, TTransport extends RequestTransport> = (
    watch: never,
    support?: ApiMethodTransportSupport<TRequestKind | SubscriptionsKind, TTransport>
) => RunningMachineSet<typeof ChainChangesGraph.nodes, typeof ChainChangesGraph.edges>;

/**
 * A connector with changes. Each call of `changes` starts one running chain changes machine for one watch, which its
 * caller owns and stops. The module's call signatures give each watch its own types. Changes poll at the clock's
 * position, so a connector with changes has a clock.
 */
export interface ConnectorWithChanges<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TClockNodes extends Record<string, NodeData>,
    TClockEdges extends Record<string, EdgeDef<TClockNodes>>,
    TClock extends RunningMachineSet<TClockNodes, TClockEdges>,
    TChanges extends Changes<TRequestKind, TTransport>,
> extends ConnectorWithClock<TRequestKind, TClients, TTransport, TClockNodes, TClockEdges, TClock> {
    changes: TChanges;
}

/**
 * A blockchain's connector: its reads, its clock, which says where the chain is with no request, and its changes,
 * which poll at the clock's position. Every connector of a blockchain is one; a connector that is not of a
 * blockchain has neither a clock nor changes.
 */
export interface BlockchainConnector<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TClockNodes extends Record<string, NodeData>,
    TClockEdges extends Record<string, EdgeDef<TClockNodes>>,
    TClock extends RunningMachineSet<TClockNodes, TClockEdges>,
    TChanges extends Changes<TRequestKind, TTransport>,
> extends ConnectorWithClock<TRequestKind, TClients, TTransport, TClockNodes, TClockEdges, TClock>,
        ConnectorWithChanges<TRequestKind, TClients, TTransport, TClockNodes, TClockEdges, TClock, TChanges> {}

/**
 * How a connector's transports are run: what each is called, its states, its client while it serves, and what a
 * failure that never reached the node looks like to the module. Each module gives its own.
 *
 * @template TConnectorName The connector's name.
 * @template TTransport The connector's transports.
 * @template TClient A transport's client: what a request runs on.
 * @template TState A state of its transports' machines, as their graphs give it.
 */
export interface ConnectorTransports<TConnectorName extends string, TTransport extends RequestTransport, TClient, TState extends RunningNode> {
    /** The connector, which names its transports (`<connector>.<transport>`). */
    connector: TConnectorName;
    /** A transport's states, as far as being usable is concerned, or `undefined` when the app did not configure it. */
    state$: (transport: TTransport) => Observable<TState> | undefined;
    /** The nodes its transports serve requests in, as nodes of their graphs. */
    servingNodes: readonly TState['node'][];
    /** A transport's client for a tenant machine, each time it serves, or `undefined` when the app did not configure it. */
    client$: (transport: TTransport, tenantMachine: RunningMachine) => Observable<TClient> | undefined;
    /** Whether a failure means a request never reached the node, rather than the node answering with an error. */
    neverReachedNode: (error: unknown) => boolean;
}

/**
 * Runs `op` on the first transport in `transportOrder` whose machine is
 * usable, its requests on the tenant machine's turns; a request that never
 * reached the node tells that transport and runs `op` on the next. With
 * none left it errors with every transport's state
 * (`ConnectionNotReadyError`). Unsubscribing cancels it.
 *
 * @param transports How the connector's transports are run.
 * @param transportOrder The transports to try, in order, as it is when the run starts.
 * @param tenantMachine The machine the requests are for.
 * @param op The request, given the transport's client.
 * @returns What `op` emits.
 */
export const runInOrder$ = <TConnectorName extends string, TTransport extends RequestTransport, TClient, TState extends RunningNode, T>(
    transports: ConnectorTransports<TConnectorName, TTransport, TClient, TState>,
    transportOrder: () => TTransport[],
    tenantMachine: RunningMachine,
    op: (client: TClient) => Observable<T>
): Observable<T> =>
    defer(() => {
        const inOrder = transportOrder();
        const notReady: TransportState<TransportName<TConnectorName, TTransport>>[] = [];
        const transportName = (transport: TTransport): TransportName<TConnectorName, TTransport> => `${transports.connector}.${transport}`;
        const attempt = (index: number): Observable<T> => {
            if (index >= inOrder.length) return throwError(() => new ConnectionNotReadyError(notReady));
            const transport = inOrder[index];
            const state$ = transports.state$(transport);
            if (state$ === undefined) return attempt(index + 1);
            return state$.pipe(
                take(1),
                switchMap((state) => {
                    const client$ = transports.servingNodes.includes(state.node) ? transports.client$(transport, tenantMachine) : undefined;
                    if (client$ === undefined) {
                        notReady.push({ transport: transportName(transport), state });
                        return attempt(index + 1);
                    }
                    return client$.pipe(
                        take(1),
                        switchMap(op),
                        catchError((error: unknown) => {
                            if (!transports.neverReachedNode(error)) return throwError(() => error);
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

/**
 * Whether a transport's machine is usable, as it changes.
 *
 * @param state$ The transport's states, or `undefined` when the app did not configure it.
 * @param servingNodes The nodes it serves requests in, as nodes of its graph.
 * @param whileConnecting Count it re-checking itself as usable.
 * @returns `true` while it serves, or re-checks itself when that counts.
 */
export const transportUsable$ = <TState extends RunningNode>(
    state$: Observable<TState> | undefined,
    servingNodes: readonly TState['node'][],
    whileConnecting: boolean
): Observable<boolean> =>
    state$ === undefined
        ? of(false)
        : state$.pipe(
              map((state) => servingNodes.includes(state.node) || (whileConnecting && state.node === 'connecting')),
              distinctUntilChanged()
          );

/**
 * The transports of a list whose machine is usable, in that order, as it changes.
 *
 * @param inOrder The transports, in order.
 * @param state$ A transport's states, or `undefined` when the app did not configure it.
 * @param servingNodes The nodes the transports serve requests in, as nodes of their graphs.
 * @param whileConnecting Count a transport re-checking itself as usable.
 * @returns The usable ones, in order.
 */
export const usableInOrder$ = <TTransport extends RequestTransport, TState extends RunningNode>(
    inOrder: TTransport[],
    state$: (transport: TTransport) => Observable<TState> | undefined,
    servingNodes: readonly TState['node'][],
    whileConnecting: boolean
): Observable<TTransport[]> =>
    inOrder.length === 0
        ? NEVER.pipe(startWith([]))
        : combineLatest(inOrder.map((transport) => transportUsable$(state$(transport), servingNodes, whileConnecting))).pipe(
              map((usable) => inOrder.filter((_, i) => usable[i]))
          );

/** A transport's states and its client, for `clientWhileServing`. */
export interface ReadyTransport<TClient, TState extends RunningNode> {
    /** The transport's states, as far as being usable is concerned. */
    state$: Observable<TState>;
    /** The nodes it serves requests in, as nodes of its graph. */
    servingNodes: readonly TState['node'][];
    /** Its client for a tenant machine, each time it serves. */
    client$(tenantMachine: RunningMachine): Observable<TClient>;
}

/**
 * A transport's client while its machine is usable.
 *
 * @param name The transport's name, for the error.
 * @param transport The transport's states and its client, or `undefined` when not configured.
 * @returns A function giving the tenant machine's client once, or erroring with `ConnectionNotReadyError`, or as not
 *   configured when the app did not configure it.
 */
export function clientWhileServing<TTransportName extends string, TClient, TState extends RunningNode>(
    name: TTransportName,
    transport: ReadyTransport<TClient, TState> | undefined
): (tenantMachine: RunningMachine) => Observable<TClient> {
    return (tenantMachine) =>
        transport === undefined
            ? throwError(() => new ConnectionNotReadyError([{ transport: name, notConfigured: true }]))
            : transport.state$.pipe(
                  take(1),
                  switchMap((state) =>
                      transport.servingNodes.includes(state.node)
                          ? transport.client$(tenantMachine).pipe(take(1))
                          : throwError(() => new ConnectionNotReadyError([{ transport: name, state }]))
                  )
              );
}

/**
 * The configurer's order for one kind of request, as given. With no order
 * given, the one configured transport that can serve it is used; with
 * several, the configurer must give the order. A transport the given order
 * names that was not provided is left out when an API method's transport
 * support is applied (`providedSupportedTransportsInConfigurersOrder`).
 *
 * @param connector The connector, for the error.
 * @param kind The kind of request, for the error.
 * @param given The configurer's order, if any.
 * @param capable The transports that can serve it.
 * @param configured Which transports are configured.
 * @returns The configurer's order.
 */
export function orderFor<TConnectorName extends string, TRequestKind extends string, TTransport extends RequestTransport>(
    connector: TConnectorName,
    kind: TRequestKind,
    given: TTransport[] | undefined,
    capable: readonly TTransport[],
    configured: (transport: TTransport) => boolean
): TTransport[] {
    if (given !== undefined) return given;
    const available = capable.filter(configured);
    if (available.length <= 1) return available;
    throw new Error(`Several ${connector} transports can serve ${kind} (${available.join(', ')}): give ${connector}.order.${kind}.`);
}

/** Whether a failure is the pool being released as its channel moved on: the asker asks the next pool. */
export const releasedAsTheChannelMovedOn = (error: unknown): boolean => error instanceof SeatPoolReleasedError;

/** The settings `createConnections` sets once for every connector, each left out for its default. */
export interface ConnectionsSettings {
    healthChecks?: { intervalMs?: number; timeoutMs?: number };
    requests?: { timeoutMs?: number };
    retries?: { initialDelayMs?: number; maxDelayMs?: number; maxAttempts?: number };
    network?: NetworkOptions;
    WebSocketCtor?: new (url: string, protocols?: string | string[]) => WebSocket;
    /** Where wallets announce themselves; the window by default. */
    walletEvents?: EventTarget;
}

/** The network every connector follows: its machine, and its probe. */
export interface NetworkConnection {
    connection: NetworkMachine;
    /** The network's checks, each one shown as it happens: the union of every connection's probe and the fallback loop's. */
    connectionProbe: ConnectionProbeMachine;
}

/**
 * What every connector shares, as `createConnections` follows it: the network's probe is the union of the fallback
 * loop's probe (`testEndpointsProbe`) and every connection's, whose members `createConnections` fills in
 * (`probeMembers$`) as the connectors give their probes.
 */
export interface ConnectionsEnvironment extends ConnectorEnvironment {
    /** The fallback loop's probe: the test endpoints. */
    testEndpointsProbe: ConnectionProbeMachine;
    /** The members of the network's probe, as the connectors give them. */
    probeMembers$: ReplaySubject<readonly ConnectionProbeMachine[]>;
}

/**
 * Starts what every connector shares: one network machine, driven by the network's probe, and the health check and
 * retry settings, set once for all of them. The app makes it first and gives it to each connector it makes, then gives
 * them all to `createConnections`.
 *
 * @param settings The settings set once for every connector.
 * @returns What every connector shares, and what `createConnections` follows it by.
 */
export function connectionsEnvironment(settings: ConnectionsSettings): ConnectionsEnvironment {
    const testEndpointsProbe = createTestEndpointsConnectionProbeMachine(settings.network);
    const probeMembers$ = new ReplaySubject<readonly ConnectionProbeMachine[]>(1);
    const networkConnectionProbe = createNetworkConnectionProbeMachine(probeMembers$, settings.network?.probeIntervalMs ?? 15_000);
    const network = createNetworkMachine(networkConnectionProbe);
    const timings: HealthCheckTimings = {
        healthCheckIntervalMs: settings.healthChecks?.intervalMs,
        healthCheckTimeoutMs: settings.healthChecks?.timeoutMs,
        requestTimeoutMs: settings.requests?.timeoutMs,
        retryBackoff: {
            initialDelayMs: settings.retries?.initialDelayMs,
            maxDelayMs: settings.retries?.maxDelayMs,
        },
    };
    return {
        network,
        networkConnectionProbe,
        timings,
        websocketSettings: {
            ...timings,
            maxFailedAttempts: settings.retries?.maxAttempts,
            // Left out when not given: rxjs's webSocket only falls back to the global WebSocket for a missing key.
            ...(settings.WebSocketCtor && { WebSocketCtor: settings.WebSocketCtor }),
        },
        walletEvents: settings.walletEvents,
        testEndpointsProbe,
        probeMembers$,
    };
}

/**
 * The connections: every connector the app has, all at once and all following one network machine. The app gives
 * every connector at once, each made by its module over what they all share, in one object by the connector's name:
 * that object's type is every connector the app has and nothing else, and it is the contract every implementor is
 * bound by.
 *
 * The network machine is driven by the network's probe (`network.connectionProbe`): the union of the fallback loop's
 * probe and every connection's probe, filled in here from each connector's probes. Every connector takes the network's
 * probe, which their pools wait on to tell an endpoint cutting a session from the internet going down.
 *
 * @param environment What every connector shares, from `connectionsEnvironment`.
 * @param connectors Every connector the app has, by its name, each made by its module over `environment`.
 * @returns Every connector by its name, the network (`network`), and `stop()` for everything.
 */
export function createConnections<TConnectors extends Record<keyof TConnectors, Connector>>(
    environment: ConnectionsEnvironment,
    connectors: TConnectors
) {
    const { network, networkConnectionProbe, testEndpointsProbe, probeMembers$ } = environment;
    const given: Connector[] = [];
    for (const name in connectors) given.push(connectors[name]);

    // Every connection's probe joins the network's, with the fallback loop's.
    combineLatest(given.map(({ connectionProbes$ }) => connectionProbes$))
        .pipe(map((probes) => [testEndpointsProbe, ...probes.flat()]))
        .subscribe(probeMembers$);

    const networkConnection: NetworkConnection = { connection: network, connectionProbe: networkConnectionProbe };
    return {
        ...connectors,
        network: networkConnection,
        stop: () => {
            given.forEach(({ stop }) => stop());
            network.stop();
            networkConnectionProbe.stop();
            testEndpointsProbe.stop();
        },
    };
}

/** Everything `createConnections` opens: every connector by its name, the network, and `stop()`. */
export type Connections<TConnectors extends Record<keyof TConnectors, Connector>> = ReturnType<typeof createConnections<TConnectors>>;

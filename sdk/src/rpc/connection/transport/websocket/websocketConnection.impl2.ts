import { type EdgeDef, type NodeState, type RunningMachine, type RunningMachineSet, type SourceNodeData, type StateUnion } from '@yaw-rx/ystate';
import {
    bufferTime,
    filter,
    map,
    merge,
    type Observable,
    type ObservedValueOf,
    of,
    pairwise,
    ReplaySubject,
    share,
    startWith,
    switchMap,
    take,
    throwError,
    timeout,
    timer,
    withLatestFrom,
} from 'rxjs';
import { currentNode$ } from '../../../../utils/machines.js';
import { rpcChain } from '../../chain/rpc2.js';
import { SERVING_NODES } from '../../connection2.js';
import {
    type ConnectionNodes,
    connectingChecks,
    connectionTransitions,
    foundExpectedNetwork$,
    type WrongNetworkCheck,
    wrongNetworkTransitions,
} from '../../connection.impl2.js';
import { type ConnectionProbeMachine } from '../../probe/connectionProbe.impl2.js';
import { createWebSocketConnectionProbeMachine } from '../../probe/probes/transports/websocketProbe.impl2.js';
import { type HealthCheckTimings, resolveHealthCheckTimings, retryDelayMs } from '../../healthCheckTimings2.js';
import { type NetworkMachine } from '../../network.impl2.js';
import { type NetworkGraph } from '../../network2.js';
import { type TransportWithConnection, type TransportWithSocket } from '../transport2.js';
import {
    type ReconnectingWebSocketConfig,
    ReconnectingWebSocketSubject,
    type SocketDropped,
    type WebSocketDecode,
    type WebSocketHeartbeat,
} from './websocket2.js';
import { pooledRawClients, type PooledTransport, type SeatPoolMetrics, type SeatWarning } from './seatPool2.js';
import {
    WebSocketConnectionGraph,
    WebSocketConnectionWithWrongNetworkGraph,
    type WebSocketConnectionWithWrongNetworkState,
} from './websocketConnection2.js';
import { isNode, nodeDataOnEntry$ } from '@yaw-rx/ystate/selectors';

/** A message received on a websocket, besides the reply to its heartbeat's ping: a push, or a reply to a request. */
export type ReceivedMessageKind = 'push' | 'reply';

/** A message sent on a websocket, besides its heartbeat's ping. */
export type SentMessageKind = 'request' | 'subscribe' | 'unsubscribe';

/** How a websocket's protocol tells its messages apart, so each can be counted as what it is. */
export interface WebSocketMessageKinds<TOut, TIn> {
    received: (message: TIn) => ReceivedMessageKind;
    sent: (message: TOut) => SentMessageKind;
}

/**
 * Each second's messages on a websocket, in and out, by kind: what we spend
 * of its endpoint's websocket budget. Endpoints count messages, not bytes,
 * and some count our requests as well as their pushes (WEBSOCKET-LIMITS.md).
 */
export interface WebSocketMessagesPerSecond {
    received: { pushes: number; replies: number; pongs: number };
    sent: { requests: number; subscribes: number; unsubscribes: number; pings: number };
}

/** The socket every websocket connection holds; it follows either graph's states. */
export type ConnectionSocket<TOut, TIn> = ReconnectingWebSocketSubject<TOut, TIn>;

/** Everything outside the graph that a websocket connection reacts to. */
export interface WebSocketConnectionEnvironment<TNodes extends typeof WebSocketConnectionGraph.nodes, TRetry, TReadFailed>
    extends HealthCheckTimings {
    /** How many attempts may fail in a row before giving up (default: no limit). */
    maxFailedAttempts?: number;
    /** The URL the socket connects to, as it changes. */
    uri$: Observable<string>;
    /** The held socket, once open: at once if it is, when it opens if not; errors if it fails to open. */
    socketOpen$: () => Observable<void>;
    /** The websocket's probe: whether the socket is up. */
    connectionProbe: ConnectionProbeMachine;
    /** The held socket failed, or a reconnect was asked for, with the URL to connect to next. */
    dropped$: Observable<SocketDropped>;
    /** The owner asks to connect again after giving up. */
    retry$: Observable<TRetry>;
    /** A request over the socket got no answer. */
    readFailed$: Observable<TReadFailed>;
    /** The network machine went offline. */
    networkWentOffline$: Observable<NodeState<typeof NetworkGraph.nodes, 'offline'>>;
    /** The network machine came back online. */
    networkCameOnline$: Observable<NodeState<typeof NetworkGraph.nodes, 'online'>>;
    /**
     * Whether the connection is over the endpoint's limit and unstable, as the seat pool determines it: from each cut
     * until the quiet window passes without another, and while a warning about `only` subscriptions stands. Replays its
     * latest value.
     */
    overwhelmed$: Observable<boolean>;
    /** The running machine's states, from `currentNode$`. */
    connection$: Observable<StateUnion<TNodes>>;
}

/** A websocket connection's environment when its check finds which network the endpoint serves. */
export interface WebSocketConnectionWithWrongNetworkEnvironment<TNodes extends typeof WebSocketConnectionGraph.nodes, TRetry, TReadFailed>
    extends WebSocketConnectionEnvironment<TNodes, TRetry, TReadFailed>,
        WrongNetworkCheck {}

/**
 * The transitions every websocket connection has: `connectionOf`'s, with
 * one attempt per entry into `connecting` (open the socket, force its probe,
 * then check its chain), the last one allowed going to `gaveUp`; the socket
 * dropping; retrying after giving up; and being over the endpoint's limit
 * (`overwhelmed`).
 *
 * - The chain check finding the expected network goes to `ready`, or to
 *   `overwhelmed` while the seat pool of the URL says the connection is over
 *   the endpoint's limit (`overwhelmed$`).
 * - From `ready`, the seat pool saying so goes to `overwhelmed`: the endpoint
 *   cut the socket recently, or a warning about `only` subscriptions stands.
 *   From `overwhelmed`, the pool saying it no longer is goes back to `ready`:
 *   the quiet window passed without another cut, and no such warning stands.
 *
 * @param environment The socket's signals, the probe and, with a wrong network check, the chain, the network and
 *   retry signals, the seat pool's facts, the machine's own states, the backoff and the attempts allowed.
 * @returns
 *   - `transitions`: the transitions, by name.
 *   - `chainChecked$`: each attempt's chain check but the last one allowed, which a network-checked graph's `wrongNetwork` reads too.
 *   - `expectedChain`: the chain it should be on, if it has a wrong network check.
 *   - `timings`: the timings resolved.
 */
function websocketTransitions<TNodes extends typeof WebSocketConnectionGraph.nodes, TRetry, TReadFailed>(
    environment:
        | WebSocketConnectionEnvironment<TNodes, TRetry, TReadFailed>
        | WebSocketConnectionWithWrongNetworkEnvironment<TNodes, TRetry, TReadFailed>
) {
    const timings = resolveHealthCheckTimings(environment);
    const maxFailedAttempts = environment.maxFailedAttempts ?? Infinity;
    const ranOut = (failedChecks: number) => failedChecks + 1 >= maxFailedAttempts;
    // A websocket that cannot be asked its chain has no wrong network check: it is on the expected chain once up.
    const expectedChain = 'chain$' in environment ? environment.expectedChain : undefined;

    // One attempt per entry into `connecting`, shared by its outcome edges: the socket opened, bounded by the check
    // timeout, then the probe forced, then the chain checked (`connectingChecks`).
    const checks = {
        state$: environment.connection$,
        probe$: of(environment.connectionProbe),
        uri$: () => environment.uri$,
        before$: (uri: string) =>
            environment.socketOpen$().pipe(
                timeout({
                    first: timings.healthCheckTimeoutMs,
                    with: () => throwError(() => new Error(`${uri} did not open within ${timings.healthCheckTimeoutMs}ms.`)),
                })
            ),
    };
    const { probeChecked$, chainChecked$ } = connectingChecks(
        'chain$' in environment ? { ...checks, chain$: environment.chain$, expectedChain: environment.expectedChain } : checks
    );
    // Each failed attempt, the probe's or the chain check's, with whether it was the last one allowed.
    const failed$ = merge(
        probeChecked$.pipe(
            filter((checked) => 'reason' in checked),
            map(({ reason, failedChecks }) => ({ error: reason, failedChecks }))
        ),
        chainChecked$.pipe(
            filter((checked) => 'error' in checked),
            map(({ error, failedChecks }) => ({ error, failedChecks }))
        )
    );
    const notLastProbeChecked$ = probeChecked$.pipe(filter((checked) => !('reason' in checked && ranOut(checked.failedChecks))));
    const notLastChainChecked$ = chainChecked$.pipe(filter((checked) => !('error' in checked && ranOut(checked.failedChecks))));

    // An attempt that found the expected network, with whether the connection is overwhelmed at that moment.
    const foundExpectedNetworkWhileOverwhelmed$ = foundExpectedNetwork$(probeChecked$, chainChecked$, expectedChain).pipe(
        withLatestFrom(environment.overwhelmed$)
    );
    const shared = connectionTransitions({
        probeChecked$: notLastProbeChecked$,
        chainChecked$: notLastChainChecked$,
        expectedChain,
        readFailed$: environment.readFailed$,
        networkWentOffline$: environment.networkWentOffline$,
        networkCameOnline$: environment.networkCameOnline$,
        state$: environment.connection$,
        timings,
    });

    const transitions = {
        ...shared,
        // An attempt that found the expected network goes to `ready` while the connection is not overwhelmed.
        checkFoundExpectedNetwork: {
            ...shared.checkFoundExpectedNetwork,
            $: () =>
                foundExpectedNetworkWhileOverwhelmed$.pipe(
                    filter(([, overwhelmed]) => !overwhelmed),
                    map(([found]) => found)
                ),
        },
        // And to `overwhelmed` while it is.
        reconnectedWithFewerSubscriptions: {
            $: () =>
                foundExpectedNetworkWhileOverwhelmed$.pipe(
                    filter(([, overwhelmed]) => overwhelmed),
                    map(([found]) => found)
                ),
            next: ({ uri }: ObservedValueOf<ReturnType<typeof foundExpectedNetwork$>>) => ({ uri, checkedAt: Date.now() }),
        },
        overwhelmed: {
            $: () => environment.overwhelmed$.pipe(filter((overwhelmed) => overwhelmed)),
            next: (_indicated: unknown, _dest: unknown, source: SourceNodeData<TNodes, 'ready'>) => ({ ...source }),
        },
        relieved: {
            $: () => environment.overwhelmed$.pipe(filter((overwhelmed) => !overwhelmed)),
            next: (_inPlace: unknown, _dest: unknown, source: SourceNodeData<TNodes, 'overwhelmed'>) => ({ ...source }),
        },
        attemptsRanOut: {
            $: () =>
                failed$.pipe(
                    filter(({ failedChecks }) => ranOut(failedChecks)),
                    map(({ error }) => error)
                ),
            next: (error: string) => ({ error }),
        },
        dropped: {
            $: () => environment.dropped$,
            // From `connecting`, the attempt counts; from a node that served, it is the first failure.
            next: ({ error, url }: SocketDropped, _dest: unknown, source: SourceNodeData<TNodes, 'connecting' | 'ready' | 'overwhelmed'>) => ({
                uri: url,
                failedChecks: ('failedChecks' in source ? source.failedChecks : 0) + 1,
                error,
            }),
        },
        retry: {
            $: () => environment.retry$,
            next: () => ({ failedChecks: 0 }),
        },
    };
    return { transitions, chainChecked$: notLastChainChecked$, expectedChain, timings };
}

/**
 * Implements the websocket connection graph over its environment.
 *
 * @param environment The socket's signals, the probe, the network and retry
 *   signals, the seat pool's facts, the machine's own states, the backoff and
 *   the attempts allowed.
 * @returns The implemented YState machine; `.close().start('connecting')` runs it.
 */
export function createWebSocketConnectionMachine<TRetry, TReadFailed>(
    environment: WebSocketConnectionEnvironment<typeof WebSocketConnectionGraph.nodes, TRetry, TReadFailed>
) {
    return WebSocketConnectionGraph.implement(websocketTransitions(environment).transitions);
}

/**
 * Implements the network-checked websocket connection graph over its
 * environment: the websocket's transitions, the chain check finding another
 * network, and checking again from `wrongNetwork` on a fresh socket after a
 * wait that doubles with each failed check.
 *
 * @param environment As `createWebSocketConnectionMachine`'s, with the chain.
 * @returns The implemented YState machine; `.close().start('connecting')` runs it.
 */
export function createWebSocketConnectionWithWrongNetworkMachine<TRetry, TReadFailed>(
    environment: WebSocketConnectionWithWrongNetworkEnvironment<typeof WebSocketConnectionWithWrongNetworkGraph.nodes, TRetry, TReadFailed>
) {
    const { transitions, chainChecked$, expectedChain, timings } = websocketTransitions(environment);
    return WebSocketConnectionWithWrongNetworkGraph.implement({
        ...transitions,
        ...wrongNetworkTransitions({ chainChecked$, expectedChain }),
        recheckDue: {
            $: () =>
                nodeDataOnEntry$(environment.connection$, 'wrongNetwork').pipe(
                    switchMap(({ failedChecks }) => timer(retryDelayMs(failedChecks, timings)))
                ),
            next: (
                _due: unknown,
                _dest: unknown,
                source: SourceNodeData<typeof WebSocketConnectionWithWrongNetworkGraph.nodes, 'wrongNetwork'>
            ) => ({
                failedChecks: source.failedChecks,
            }),
        },
    });
}

/** What `websocketConnection` opens a websocket with: the reconnecting socket's configuration, and what it is for. */
export interface WebSocketConnectionOptions<TOut, TIn, TRawClient, TSubscription> extends ReconnectingWebSocketConfig<TOut, TIn> {
    heartbeat: WebSocketHeartbeat<TOut, TIn>;
    /** How the socket's text becomes a message. */
    decode: WebSocketDecode<TIn>;
    network: NetworkMachine;
    networkConnectionProbe: ConnectionProbeMachine;
    transport: PooledTransport<ConnectionSocket<TOut, TIn>, TIn, TRawClient, TSubscription>;
    /**
     * The chain's current position, from its clock, which each subscription's lag is measured against
     * (default: none, for a websocket on no chain; every lag is then unknown).
     */
    chainPosition$?: Observable<bigint>;
    /** How the websocket's protocol tells its messages apart, for counting them. */
    messageKinds: WebSocketMessageKinds<TOut, TIn>;
}

/** `websocketConnection`'s options for a websocket whose check finds which network the endpoint serves. */
export interface WebSocketConnectionWithWrongNetworkOptions<TOut, TIn, TRawClient, TSubscription>
    extends WebSocketConnectionOptions<TOut, TIn, TRawClient, TSubscription> {
    /** Asks the socket for its chain; errors when it gets no answer. */
    askChain: (socket: ConnectionSocket<TOut, TIn>) => Observable<string>;
    /** The chain the websocket should be on. */
    expectedChain: string;
}

/**
 * What every websocket transport is built from: its running connection machine, socket, probe and raw clients, and
 * how it stops. A module's websocket adds its client over the raw clients.
 */
export interface WebSocketConnection<
    TConnectionNodes extends ConnectionNodes,
    TConnectionEdges extends Record<string, EdgeDef<TConnectionNodes>>,
    TOut,
    TIn,
    TRawClient,
> extends TransportWithConnection<TConnectionNodes, TConnectionEdges, RunningMachineSet<TConnectionNodes, TConnectionEdges>>,
        TransportWithSocket<ConnectionSocket<TOut, TIn>> {
    /** The transport's own raw client, for the tenant machine, each time the connection serves. */
    rawClient$(tenantMachine: RunningMachine): Observable<TRawClient>;
    /** Closes the socket, which stops the machine. */
    stop(): void;
    /** Each second's measurements of the seat pool of the URL the socket connects to. */
    metrics$: Observable<SeatPoolMetrics>;
    /** The `only` subscriptions the endpoint the socket connects to will not carry, as they change. */
    warnings$: Observable<SeatWarning>;
    /** Each second's messages on the socket, in and out, by kind. */
    messagesPerSecond$: Observable<WebSocketMessagesPerSecond>;
}

/**
 * Opens a reconnecting websocket with its running connection machine
 * (`WebSocketConnectionGraph`, or `WebSocketConnectionWithWrongNetworkGraph`
 * when it can be asked its chain), its probe, and its seat pools, the
 * websocket's counterpart of `httpConnection`. Each module's websocket calls
 * it with its transport, and one that can be asked its chain with how it is
 * asked.
 *
 * - `rawClient$(tenantMachine)` gives the transport's own raw client for the URL
 *   the socket is on, each time the connection serves, one per URL and per
 *   tenant machine. Its subscriptions go through that URL's seat pool on the
 *   tenant machine's behalf, never straight onto the socket; the pool makes
 *   them on each socket and carries them across sockets.
 * - The probe checks the socket from what comes in on it and its transport
 *   failures, with the heartbeat as its test query. While the connection
 *   serves over the socket, a failed check that a transport failure started,
 *   or during which the socket failed, drops it, as does a reconnect asked
 *   for; any other failed check got no answer over the open socket, and
 *   checks it again from `connecting` (`readFailed`).
 * - The connection is `overwhelmed` while the seat pool of the URL the socket
 *   connects to says so.
 * - When the socket connects to another URL, the seat pool of the URL it
 *   left is released, as the grants are on http: every asker is told, and
 *   asks again for the URL the socket now connects to.
 *
 * @param environment The socket's configuration and heartbeat, the network, the network's probe, the transport, and,
 *   for a websocket that can be asked its chain, how it is asked and the chain it should be on.
 * @returns The websocket connection (`WebSocketConnection`):
 *   - `connection`: the running connection machine.
 *   - `socket`: the reconnecting websocket.
 *   - `connectionProbe`: its running probe.
 *   - `rawClient$(tenantMachine)`: the transport's own raw client for the URL the socket is on, each time the connection
 *     serves, its subscriptions on the tenant machine's behalf.
 *   - `metrics$`: each second's measurements of the seat pool of the URL the socket connects to.
 *   - `warnings$`: the `only` subscriptions that endpoint will not carry, as they change.
 *   - `messagesPerSecond$`: each second's messages on the socket, in and out, by kind.
 */
export function websocketConnection<TOut, TIn, TRawClient, TSubscription>(
    environment: WebSocketConnectionWithWrongNetworkOptions<TOut, TIn, TRawClient, TSubscription>
): WebSocketConnection<
    typeof WebSocketConnectionWithWrongNetworkGraph.nodes,
    typeof WebSocketConnectionWithWrongNetworkGraph.edges,
    TOut,
    TIn,
    TRawClient
>;
export function websocketConnection<TOut, TIn, TRawClient, TSubscription>(
    environment: WebSocketConnectionOptions<TOut, TIn, TRawClient, TSubscription>
): WebSocketConnection<typeof WebSocketConnectionGraph.nodes, typeof WebSocketConnectionGraph.edges, TOut, TIn, TRawClient>;
export function websocketConnection<TOut, TIn, TRawClient, TSubscription>(
    environment:
        | WebSocketConnectionOptions<TOut, TIn, TRawClient, TSubscription>
        | WebSocketConnectionWithWrongNetworkOptions<TOut, TIn, TRawClient, TSubscription>
):
    | WebSocketConnection<typeof WebSocketConnectionGraph.nodes, typeof WebSocketConnectionGraph.edges, TOut, TIn, TRawClient>
    | WebSocketConnection<
          typeof WebSocketConnectionWithWrongNetworkGraph.nodes,
          typeof WebSocketConnectionWithWrongNetworkGraph.edges,
          TOut,
          TIn,
          TRawClient
      > {
    const { decode, network, networkConnectionProbe, transport, heartbeat, chainPosition$, messageKinds } = environment;
    // Each graph's machine goes to its own subject, so its states are typed by its own graph; the socket follows either.
    const started$ = new ReplaySubject<RunningMachineSet<typeof WebSocketConnectionGraph.nodes, typeof WebSocketConnectionGraph.edges>>(1);
    const startedWithWrongNetwork$ = new ReplaySubject<
        RunningMachineSet<typeof WebSocketConnectionWithWrongNetworkGraph.nodes, typeof WebSocketConnectionWithWrongNetworkGraph.edges>
    >(1);
    // Every state of the plain graph is a state of the network-checked one, which adds `wrongNetwork`.
    const connection$: Observable<WebSocketConnectionWithWrongNetworkState> = merge(
        currentNode$(started$),
        currentNode$(startedWithWrongNetwork$)
    );
    const timings = resolveHealthCheckTimings(environment);
    const socket = new ReconnectingWebSocketSubject(environment, decode, connection$);
    // A socket is one session of the pools.
    const pooled = pooledRawClients(
        socket,
        { uri$: socket.url$, serving$: socket.serving$, closes$: socket.channel.closes$, received$: socket.channel.received$ },
        transport,
        networkConnectionProbe,
        chainPosition$
    );

    const connectionProbe = createWebSocketConnectionProbeMachine(socket, heartbeat, heartbeat.timeoutMs ?? timings.healthCheckTimeoutMs);
    // Each attempt to connect, each entry into `connecting`, with the URL its socket connects to.
    const attempt$ = connection$.pipe(
        filter(isNode('connecting')),
        withLatestFrom(socket.url$),
        map(([, uri]) => uri)
    );
    // When the socket last failed: the endpoint closed it, or it was lost.
    const socketFailedAt$ = socket.transportFailures$.pipe(
        map(() => Date.now()),
        startWith(-Infinity)
    );
    // Each check the probe failed while the connection serves over the socket: one that a transport failure started,
    // or during which the socket failed, found the socket failed; any other got no answer over it.
    const probeCheckFailed$ = connectionProbe.state$.pipe(
        pairwise(),
        withLatestFrom(connection$, socket.url$, socketFailedAt$),
        filter(([[checking, failed], state]) => checking.node === 'checking' && failed.node === 'disconnected' && SERVING_NODES.includes(state.node)),
        map(([[checking, failed], , uri, socketFailedAt]) => ({
            socketFailed:
                checking.node === 'checking' &&
                (checking.data.transportFailure !== undefined || socketFailedAt >= checking.data.startedAt),
            error: `The websocket to ${uri} failed: ${failed.node === 'disconnected' ? failed.data.reason : ''}`,
            uri,
        }))
    );
    const probeFoundSocketFailed$ = probeCheckFailed$.pipe(
        filter(({ socketFailed }) => socketFailed),
        map(({ error, uri }): SocketDropped => ({ error, url: uri }))
    );
    const probeGotNoAnswer$ = probeCheckFailed$.pipe(filter(({ socketFailed }) => !socketFailed));

    const machineEnvironment = {
        retryBackoff: environment.retryBackoff,
        healthCheckTimeoutMs: environment.healthCheckTimeoutMs,
        // Every one of the endpoint's addresses gets the attempts allowed, as the attempts go round them in turn.
        maxFailedAttempts:
            environment.maxFailedAttempts === undefined
                ? undefined
                : environment.maxFailedAttempts * (environment.urls?.length ?? 1),
        uri$: socket.url$,
        socketOpen$: () => socket.socketOpen$(),
        connectionProbe,
        dropped$: merge(probeFoundSocketFailed$, socket.reconnectRequested$),
        retry$: socket.retry$,
        readFailed$: probeGotNoAnswer$,
        networkWentOffline$: network.state$.pipe(filter(isNode('offline'))),
        networkCameOnline$: network.state$.pipe(filter(isNode('online'))),
        overwhelmed$: pooled.overwhelmed$,
    };

    // The seat pool of a URL the socket leaves is released.
    const leaving = socket.url$.pipe(pairwise()).subscribe(([left]) => pooled.release(left, `The websocket moved on from ${left}.`));

    /**
     * The transport over the started connection machine, which ends with it.
     *
     * @param connection The running connection machine.
     * @returns The transport.
     */
    const transportFor = <TConnectionNodes extends ConnectionNodes, TConnectionEdges extends Record<string, EdgeDef<TConnectionNodes>>>(
        connection: RunningMachineSet<TConnectionNodes, TConnectionEdges>
    ): WebSocketConnection<TConnectionNodes, TConnectionEdges, TOut, TIn, TRawClient> => {
        // Its owner ends the websocket by completing its socket (`socket.complete()`), which stops the machine.
        socket.close$.pipe(take(1)).subscribe(() => connection.stop());
        // The probe, the pools and the socket end with the machine.
        connection.status$
            .pipe(
                filter((status) => status !== 'running'),
                take(1)
            )
            .subscribe(() => {
                leaving.unsubscribe();
                connectionProbe.stop();
                pooled.stop();
                socket.end();
            });
        return {
            connection,
            socket,
            connectionProbe,
            stop: () => socket.complete(),
            // The tenant machine's raw client each time the connection serves: the seat pool's for the URL the socket
            // is on, its requests and the chain's subscriptions on the tenant machine's turns.
            rawClient$: (tenantMachine: RunningMachine): Observable<TRawClient> =>
                connection$.pipe(
                    filter((state) => SERVING_NODES.includes(state.node)),
                    switchMap(() => pooled.rawClient$(tenantMachine).pipe(take(1)))
                ),
            metrics$: pooled.metrics$,
            warnings$: pooled.warnings$,
            messagesPerSecond$: merge(
                socket.channel.received$.pipe(
                    map(({ message }): ReceivedMessageKind | 'pong' => (heartbeat.isPong(message) ? 'pong' : messageKinds.received(message)))
                ),
                socket.channel.sent$.pipe(
                    map(({ message }): SentMessageKind | 'ping' => (message === heartbeat.ping ? 'ping' : messageKinds.sent(message)))
                )
            ).pipe(
                bufferTime(1000),
                map(
                    (kinds): WebSocketMessagesPerSecond => {
                        const count = (kind: ReceivedMessageKind | SentMessageKind | 'pong' | 'ping') =>
                            kinds.filter((each) => each === kind).length;
                        return {
                            received: { pushes: count('push'), replies: count('reply'), pongs: count('pong') },
                            sent: {
                                requests: count('request'),
                                subscribes: count('subscribe'),
                                unsubscribes: count('unsubscribe'),
                                pings: count('ping'),
                            },
                        };
                    }
                ),
                share()
            ),
        };
    };

    if ('askChain' in environment) {
        // The websocket's chain: the chain of the URL its socket connects to on each attempt to connect, asked over
        // the socket, each request timing out from when it is sent.
        const chain$ = rpcChain(attempt$, connectionProbe, (uri) =>
            environment.askChain(socket).pipe(
                timeout({
                    first: timings.healthCheckTimeoutMs,
                    with: () => throwError(() => new Error(`${uri} did not answer within ${timings.healthCheckTimeoutMs}ms.`)),
                })
            )
        );
        const connection = createWebSocketConnectionWithWrongNetworkMachine({
            ...machineEnvironment,
            chain$,
            expectedChain: environment.expectedChain,
            connection$: currentNode$(startedWithWrongNetwork$),
        })
            .close()
            .start('connecting');
        startedWithWrongNetwork$.next(connection);
        started$.complete();
        return transportFor(connection);
    }
    const connection = createWebSocketConnectionMachine({ ...machineEnvironment, connection$: currentNode$(started$) })
        .close()
        .start('connecting');
    started$.next(connection);
    startedWithWrongNetwork$.complete();
    return transportFor(connection);
}

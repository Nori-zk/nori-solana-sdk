import { type RunningMachine } from '@yaw-rx/ystate';
import {
    defer,
    EMPTY,
    filter,
    map,
    merge,
    type Observable,
    pairwise,
    ReplaySubject,
    switchMap,
    take,
    throwError,
    timeout,
    timer,
    withLatestFrom,
} from 'rxjs';
import { atNode, dataOnEntry$, requestOnEntry$, stateOf$, type StartedMachine, withOutcome } from '../../utils/machines.js';
import { SERVING_NODES } from './connection.js';
import {
    connectionTransitions,
    type HealthCheck,
    wrongNetworkTransitions,
    settledHealthCheck$,
} from './connection.impl.js';
import { type ConnectionProbeMachine, createConnectionProbeMachine } from './connectionProbe.impl.js';
import { type HealthCheckTimings, resolveHealthCheckTimings, retryDelayMs } from './healthCheckTimings.js';
import { type NetworkMachine } from './network.impl.js';
import { type ReconnectingWebSocketConfig, ReconnectingWebSocketSubject, type WebSocketHeartbeat } from './websocket.js';
import { pooledClients, type PooledTransport } from './websocketSeatPool.js';
import {
    WebSocketConnectionGraph,
    type WebSocketConnectionState,
    WebSocketConnectionWithWrongNetworkGraph,
    type WebSocketConnectionWithWrongNetworkState,
} from './websocketConnection.js';

/** Everything outside the graph that a websocket connection reacts to. */
export interface WebSocketConnectionEnvironment<THealth>
    extends Pick<HealthCheckTimings, 'retryBackoff' | 'healthCheckTimeoutMs'> {
    /** How many attempts may fail in a row before giving up (default: no limit). */
    maxFailedAttempts?: number;
    /** The URL the socket connects to, as it changes. */
    url$: Observable<string>;
    /** The held socket, once open: at once if it is, when it opens if not; errors if it fails to open. */
    socketOpen$: () => Observable<void>;
    /**
     * Checks the network the open socket serves, once. Emits what it found;
     * errors when it gets no answer.
     */
    checkHealth: (machine: RunningMachine, url: string) => Observable<Exclude<HealthCheck<THealth>, { outcome: 'failed' }>>;
    /** The held socket failed, or a reconnect was asked for, with the URL to connect to next. */
    dropped$: Observable<{ error: string; url: string }>;
    /** The owner asks to connect again after giving up. */
    retry$: Observable<unknown>;
    /** A request over the socket got no answer. */
    readFailed$: Observable<unknown>;
    /** The network machine went offline. */
    networkWentOffline$: Observable<unknown>;
    /** The network machine came back online. */
    networkCameOnline$: Observable<unknown>;
    /** The owner is closing the connection. */
    close$: Observable<unknown>;
    /**
     * Whether the connection is over the endpoint's limit and unstable, as the seat pool determines it: from each cut
     * until the quiet window passes without another, and while a `wssOnly` warning stands. Replays its latest value.
     */
    overwhelmed$: Observable<boolean>;
    /** The running machine's states, from `stateOf$`. */
    connection$: Observable<WebSocketConnectionState | WebSocketConnectionWithWrongNetworkState>;
    /** The running machine, once started. */
    started$: Observable<RunningMachine>;
}

/** What the nodes that serve carry. */
type Serving = { url: string; checkedAt: number; health: unknown };

/**
 * The transitions every websocket connection has: `connectionOf`'s, with
 * one attempt per entry into `connecting` (open the socket, then check it),
 * the last one allowed going to `gaveUp`; the socket dropping; retrying
 * after giving up; and being over the endpoint's limit (`overwhelmed`).
 *
 * - A check that finds the expected network goes to `ready`, or, while
 *   reconnecting with a subscription fewer, to `overwhelmed`.
 * - From `ready`, the endpoint indicating too many subscriptions goes to
 *   `overwhelmed`; from `overwhelmed`, the reduced set being in place goes
 *   back to `ready`.
 *
 * @param environment The socket's signals, the check, the network, retry and
 *   close signals, the seat pool's facts, the machine's own states, the
 *   backoff and the attempts allowed.
 * @returns
 *   - `transitions`: the transitions, by name.
 *   - `check$`: each attempt's check but the last one allowed, which a network-checked graph's `wrongNetwork` reads too.
 *   - `timings`: the timings resolved.
 */
function websocketTransitions<THealth>(environment: WebSocketConnectionEnvironment<THealth>) {
    const timings = resolveHealthCheckTimings(environment);
    const maxFailedAttempts = environment.maxFailedAttempts ?? Infinity;

    // One attempt per entry into `connecting`, shared by its outcome edges,
    // with whether it was the last one allowed. Opening is bounded by the
    // check timeout, and each check request by its own timeout from when it is sent.
    const attempt$ = requestOnEntry$(environment.connection$, 'connecting', ({ failedChecks }) =>
        environment.url$.pipe(
            take(1),
            switchMap((url) =>
                settledHealthCheck$(
                    environment.started$.pipe(
                        take(1),
                        switchMap((machine) =>
                            environment
                                .socketOpen$()
                                .pipe(
                                    timeout({
                                        first: timings.healthCheckTimeoutMs,
                                        with: () =>
                                            throwError(
                                                () => new Error(`${url} did not open within ${timings.healthCheckTimeoutMs}ms.`)
                                            ),
                                    }),
                                    switchMap(() => environment.checkHealth(machine, url))
                                )
                        )
                    ),
                    url
                )
            ),
            map((check) => ({ check, ranOut: check.outcome === 'failed' && failedChecks + 1 >= maxFailedAttempts }))
        )
    );

    const check$ = attempt$.pipe(
        filter(({ ranOut }) => !ranOut),
        map(({ check }) => check)
    );

    // A check that found the expected network, with whether the connection is overwhelmed at that moment.
    const foundExpectedNetwork$ = withOutcome(check$, 'onExpectedNetwork').pipe(withLatestFrom(environment.overwhelmed$));
    const shared = connectionTransitions<THealth, object>({
        check$,
        readFailed$: environment.readFailed$,
        networkWentOffline$: environment.networkWentOffline$,
        networkCameOnline$: environment.networkCameOnline$,
        close$: environment.close$,
        state$: environment.connection$,
        timings,
        carry: () => ({}),
    });

    const transitions = {
        ...shared,
        // A check that found the expected network goes to `ready` while the connection is not overwhelmed.
        checkFoundExpectedNetwork: {
            ...shared.checkFoundExpectedNetwork,
            $: () =>
                foundExpectedNetwork$.pipe(
                    filter(([, overwhelmed]) => !overwhelmed),
                    map(([check]) => check)
                ),
        },
        // And to `overwhelmed` while it is.
        reconnectedWithFewerSubscriptions: {
            $: () =>
                foundExpectedNetwork$.pipe(
                    filter(([, overwhelmed]) => overwhelmed),
                    map(([check]) => check)
                ),
            next: ({ url, health, checkedAt }: Extract<HealthCheck<THealth>, { outcome: 'onExpectedNetwork' }>): Serving => ({
                url,
                health,
                checkedAt,
            }),
        },
        overwhelmed: {
            $: () => environment.overwhelmed$.pipe(filter((overwhelmed) => overwhelmed)),
            next: (_indicated: unknown, _dest: unknown, source: Serving): Serving => ({ ...source }),
        },
        relieved: {
            $: () => environment.overwhelmed$.pipe(filter((overwhelmed) => !overwhelmed)),
            next: (_inPlace: unknown, _dest: unknown, source: Serving): Serving => ({ ...source }),
        },
        attemptsRanOut: {
            $: () =>
                attempt$.pipe(
                    filter(({ ranOut }) => ranOut),
                    map(({ check }) => (check.outcome === 'failed' ? check.error : ''))
                ),
            next: (error: string) => ({ error }),
        },
        dropped: {
            $: () => environment.dropped$,
            // From `connecting`, the attempt counts; from a node that served, it is the first failure.
            next: ({ error, url }: { error: string; url: string }, _dest: unknown, source: object) => ({
                url,
                failedChecks: ('failedChecks' in source && typeof source.failedChecks === 'number' ? source.failedChecks : 0) + 1,
                error,
            }),
        },
        retry: {
            $: () => environment.retry$,
            next: () => ({ failedChecks: 0 }),
        },
    };
    return { transitions, check$, timings };
}

/**
 * Implements the websocket connection graph over its environment.
 *
 * @param environment The socket's signals, the check, the network, retry and
 *   close signals, the seat pool's facts, the machine's own states, the
 *   backoff and the attempts allowed.
 * @returns The implemented YState machine; `.close().start('connecting')` runs it.
 */
export function createWebSocketConnectionMachine<THealth>(environment: WebSocketConnectionEnvironment<THealth>) {
    return WebSocketConnectionGraph.implement(websocketTransitions(environment).transitions);
}

/**
 * Implements the network-checked websocket connection graph over its
 * environment: the websocket's transitions, the check finding another
 * network, and checking again from `wrongNetwork` on a fresh socket after a
 * wait that doubles with each failed check.
 *
 * @param environment As `createWebSocketConnectionMachine`'s.
 * @returns The implemented YState machine; `.close().start('connecting')` runs it.
 */
export function createWebSocketConnectionWithWrongNetworkMachine<THealth>(
    environment: WebSocketConnectionEnvironment<THealth>
) {
    const { transitions, check$, timings } = websocketTransitions(environment);
    return WebSocketConnectionWithWrongNetworkGraph.implement({
        ...transitions,
        ...wrongNetworkTransitions<THealth, object>({ check$, carry: () => ({}) }),
        recheckDue: {
            $: () =>
                dataOnEntry$(environment.connection$, 'wrongNetwork').pipe(
                    switchMap(({ failedChecks }) => timer(retryDelayMs(failedChecks, timings)))
                ),
            next: (_due: unknown, _dest: unknown, source: { failedChecks: number }) => ({
                failedChecks: source.failedChecks,
            }),
        },
    });
}

/**
 * Opens a reconnecting websocket with its running connection machine
 * (`WebSocketConnectionGraph`, or `WebSocketConnectionWithWrongNetworkGraph`
 * when its check can find another network), its probe, and its seat pools,
 * the websocket's counterpart of `httpConnection`. Each vendor's websocket
 * (Ethereum's, Solana's, Nori's) calls it with its transport and its check.
 *
 * - `clientOf(url, machine)` gives the transport's client for the URL, one
 *   per URL and per machine. Its subscriptions go through that URL's seat
 *   pool on the machine's behalf, never straight onto the socket; the pool
 *   makes them on each socket and carries them across sockets.
 * - The probe checks the socket from what comes in on it and its transport
 *   failures, with the heartbeat as its test query. The connection drops
 *   when the probe finds the socket failed while the connection serves over
 *   it, or when a reconnect is asked for.
 * - The connection is `overwhelmed` while the seat pool of the URL the socket
 *   connects to says so.
 * - When the socket connects to another URL, the seat pool of the URL it
 *   left is released, as the grants are on http: every asker is told, and
 *   asks again for the URL the socket now connects to.
 *
 * @param environment The socket's configuration and heartbeat, the network, the network's probe, the transport, the
 *   check of the open socket, and whether that check can find another network.
 * @returns The running machine, with:
 *   - `socket`: the reconnecting websocket.
 *   - `connectionProbe`: its running probe.
 *   - `clientOf(url, machine)`: the transport's client for the URL, its subscriptions on the machine's behalf.
 *   - `metrics$`: each second's measurements of the seat pool of the URL the socket connects to.
 *   - `warnings$`: the `wssOnly` subscriptions that endpoint will not carry, as they change.
 */
export function websocketConnection<T, THealth, TClient, TSubscription>(
    environment: ReconnectingWebSocketConfig<T> & {
        heartbeat: WebSocketHeartbeat<T>;
        network: NetworkMachine;
        networkConnectionProbe: Pick<ConnectionProbeMachine, 'event$'>;
        transport: PooledTransport<T, TClient, TSubscription>;
        checkHealth: (socket: ReconnectingWebSocketSubject<T>, url: string) => Observable<Exclude<HealthCheck<THealth>, { outcome: 'failed' }>>;
        canFindAnotherNetwork: boolean;
    }
) {
    const { network, networkConnectionProbe, transport, heartbeat } = environment;
    const started$ = new ReplaySubject<StartedMachine<WebSocketConnectionState | WebSocketConnectionWithWrongNetworkState>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    const connection$ = stateOf$(started$);
    const timings = resolveHealthCheckTimings(environment);
    const socket = new ReconnectingWebSocketSubject<T>(environment, connection$);
    const pooled = pooledClients(socket, transport, networkConnectionProbe);

    const connectionProbe = createConnectionProbeMachine({
        received$: socket.channel.received$,
        transportFailures$: socket.transportFailures$,
        testQuery: pingTestQuery(socket, heartbeat),
        intervalMs: heartbeat.intervalMs,
        timeoutMs: heartbeat.timeoutMs ?? timings.healthCheckTimeoutMs,
    });
    // The probe finding the socket failed, while the connection serves over it.
    const probeFoundSocketFailed$ = connectionProbe.event$.pipe(
        filter(({ to }) => to === 'disconnected'),
        switchMap(() => connectionProbe.state$.pipe(filter(atNode('disconnected')), take(1))),
        withLatestFrom(connection$, socket.url$),
        filter(([, state]) => SERVING_NODES.includes(state.node)),
        map(([{ data }, , url]) => ({ error: `The websocket to ${url} failed: ${data.reason}`, url }))
    );

    const machineEnvironment: WebSocketConnectionEnvironment<THealth> = {
        retryBackoff: environment.retryBackoff,
        healthCheckTimeoutMs: environment.healthCheckTimeoutMs,
        maxFailedAttempts: environment.maxFailedAttempts,
        url$: socket.url$,
        socketOpen$: () => socket.socketOpen$(),
        dropped$: merge(probeFoundSocketFailed$, socket.reconnectRequested$),
        retry$: socket.retry$,
        readFailed$: socket.readFailed$,
        networkWentOffline$: network.state$.pipe(filter(atNode('offline'))),
        networkCameOnline$: network.state$.pipe(filter(atNode('online'))),
        close$: socket.close$,
        connection$,
        started$: running$,
        overwhelmed$: socket.url$.pipe(switchMap((url) => pooled.overwhelmedOf(url))),
        // The check times out from when it is sent, so a check whose answer never comes fails the attempt.
        checkHealth: (_machine, url) =>
            environment.checkHealth(socket, url).pipe(
                timeout({
                    first: timings.healthCheckTimeoutMs,
                    with: () => throwError(() => new Error(`${url} did not answer its check within ${timings.healthCheckTimeoutMs}ms.`)),
                })
            ),
    };

    // The seat pool of a URL the socket leaves is released.
    const leaving = socket.url$.pipe(pairwise()).subscribe(([left]) => pooled.release(left, `The websocket moved on from ${left}.`));

    const connection: StartedMachine<WebSocketConnectionState | WebSocketConnectionWithWrongNetworkState> &
        Pick<RunningMachine, 'status$' | 'event$'> = environment.canFindAnotherNetwork
        ? createWebSocketConnectionWithWrongNetworkMachine<THealth>(machineEnvironment).close().start('connecting')
        : createWebSocketConnectionMachine<THealth>(machineEnvironment).close().start('connecting');
    started$.next(connection);
    running$.next(connection);
    // The probe, the pools and the socket end with the machine.
    connection.status$
        .pipe(
            filter((status) => status !== 'running'),
            take(1)
        )
        .subscribe(() => {
            leaving.unsubscribe();
            connectionProbe.stop();
            pooled.close();
            socket.end();
        });
    return Object.assign(connection, {
        socket,
        connectionProbe,
        clientOf: pooled.clientOf,
        /** Each second's measurements of the seat pool of the URL the socket connects to. */
        metrics$: socket.url$.pipe(switchMap((url) => pooled.metricsOf(url))),
        /** The `wssOnly` subscriptions the endpoint the socket connects to will not carry, as they change. */
        warnings$: socket.url$.pipe(switchMap((url) => pooled.warningsOf(url))),
    });
}

/** A websocket's running connection machine, with its socket, probe and clients. */
export type WebSocketConnection<TClient> = ReturnType<typeof websocketConnection<unknown, unknown, TClient, unknown>>;

/**
 * The socket's test query, from its heartbeat: the reply listened for, then
 * `ping` sent.
 *
 * @param socket The reconnecting websocket.
 * @param heartbeat Its heartbeat.
 * @returns The test query: the reply once.
 */
const pingTestQuery =
    <T>(socket: ReconnectingWebSocketSubject<T>, heartbeat: WebSocketHeartbeat<T>) =>
    (): Observable<T> =>
        merge(
            socket.channel.received$.pipe(
                map(({ message }) => message),
                filter(heartbeat.isPong)
            ),
            defer(() => {
                socket.next(heartbeat.ping);
                return EMPTY;
            })
        ).pipe(take(1));

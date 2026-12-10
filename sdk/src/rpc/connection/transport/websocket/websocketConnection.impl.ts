import { type SourceNodeData, type StateUnion, type RunningMachineSet } from '@yaw-rx/ystate';
import {
    bufferTime,
    filter,
    map,
    merge,
    type Observable,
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
import { type ConnectionChain } from '../../chain/chain.js';
import { rpcChain } from '../../chain/rpc.js';
import { SERVING_NODES } from '../../connection.js';
import { connectingChecks, connectionTransitions, foundExpectedNetwork$, wrongNetworkTransitions } from '../../connection.impl.js';
import { type ConnectionProbeMachine } from '../../probe/connectionProbe.impl.js';
import { createWebSocketConnectionProbeMachine } from '../../probe/probes/transports/websocketProbe.impl.js';
import { type HealthCheckTimings, resolveHealthCheckTimings, retryDelayMs } from '../../healthCheckTimings.js';
import { type NetworkMachine } from '../../network.impl.js';
import { type ReconnectingWebSocketConfig, ReconnectingWebSocketSubject, type WebSocketDecode, type WebSocketHeartbeat } from './websocket.js';
import { pooledClients, type PooledTransport } from './seatPool.js';
import { type Transport } from '../transport.js';
import {
    WebSocketConnectionGraph,
    WebSocketConnectionWithWrongNetworkGraph,
} from './websocketConnection.js';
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

/** Everything outside the graph that a websocket connection reacts to. */
export interface WebSocketConnectionEnvironment<TNodes extends typeof WebSocketConnectionGraph.nodes>
    extends Pick<HealthCheckTimings, 'retryBackoff' | 'healthCheckTimeoutMs'> {
    /** How many attempts may fail in a row before giving up (default: no limit). */
    maxFailedAttempts?: number;
    /** The URL the socket connects to, as it changes. */
    url$: Observable<string>;
    /** The held socket, once open: at once if it is, when it opens if not; errors if it fails to open. */
    socketOpen$: () => Observable<void>;
    /** The websocket's probe: whether the socket is up. */
    connectionProbe: ConnectionProbeMachine;
    /** The websocket's chain, for a websocket that can be asked it; one that cannot is on the expected chain once up. */
    chain$?: ConnectionChain;
    /** The chain the websocket should be on, for a websocket that can be asked it. */
    expectedChain?: string;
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
    /**
     * Whether the connection is over the endpoint's limit and unstable, as the seat pool determines it: from each cut
     * until the quiet window passes without another, and while a warning about `only` subscriptions stands. Replays its
     * latest value.
     */
    overwhelmed$: Observable<boolean>;
    /** The running machine's states, from `currentNode$`. */
    connection$: Observable<StateUnion<TNodes>>;
}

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
 * @param environment The socket's signals, the probe and the chain, the
 *   network and retry signals, the seat pool's facts, the machine's own
 *   states, the backoff and the attempts allowed.
 * @returns
 *   - `transitions`: the transitions, by name.
 *   - `chainChecked$`: each attempt's chain check but the last one allowed, which a network-checked graph's `wrongNetwork` reads too.
 *   - `expectedChain`: the chain of its chain question, if it has one.
 *   - `timings`: the timings resolved.
 */
function websocketTransitions<TNodes extends typeof WebSocketConnectionGraph.nodes>(
    environment: WebSocketConnectionEnvironment<TNodes>
) {
    const timings = resolveHealthCheckTimings(environment);
    const maxFailedAttempts = environment.maxFailedAttempts ?? Infinity;
    const ranOut = (failedChecks: number) => failedChecks + 1 >= maxFailedAttempts;
    // A websocket that cannot be asked its chain has no chain question: it is on the expected chain once up.
    const expectedChain = environment.chain$ === undefined ? undefined : environment.expectedChain;

    // One attempt per entry into `connecting`, shared by its outcome edges: the socket opened, bounded by the check
    // timeout, then the probe forced, then the chain checked (`connectingChecks`).
    const { probeChecked$, chainChecked$ } = connectingChecks({
        state$: environment.connection$,
        probe$: of(environment.connectionProbe),
        chain$: environment.chain$,
        expectedChain,
        url$: () => environment.url$,
        before$: (url) =>
            environment.socketOpen$().pipe(
                timeout({
                    first: timings.healthCheckTimeoutMs,
                    with: () => throwError(() => new Error(`${url} did not open within ${timings.healthCheckTimeoutMs}ms.`)),
                })
            ),
    });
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
            next: ({ url }: { url: string }) => ({ url, checkedAt: Date.now() }),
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
            next: ({ error, url }: { error: string; url: string }, _dest: unknown, source: SourceNodeData<TNodes, 'connecting' | 'ready' | 'overwhelmed'>) => ({
                url,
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
export function createWebSocketConnectionMachine(environment: WebSocketConnectionEnvironment<typeof WebSocketConnectionGraph.nodes>) {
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
export function createWebSocketConnectionWithWrongNetworkMachine(
    environment: WebSocketConnectionEnvironment<typeof WebSocketConnectionWithWrongNetworkGraph.nodes>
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
            next: (_due: unknown, _dest: unknown, source: { failedChecks: number }) => ({
                failedChecks: source.failedChecks,
            }),
        },
    });
}

/**
 * Opens a reconnecting websocket with its running connection machine
 * (`WebSocketConnectionGraph`, or `WebSocketConnectionWithWrongNetworkGraph`
 * when it can be asked its chain), its probe, and its seat pools, the
 * websocket's counterpart of `httpConnection`. Each vendor's websocket
 * (Ethereum's, Solana's, Nori's) calls it with its transport, and Ethereum's
 * with how it is asked its chain.
 *
 * - `clientOf(url, machine)` gives the transport's client for the URL, one
 *   per URL and per machine. Its subscriptions go through that URL's seat
 *   pool on the machine's behalf, never straight onto the socket; the pool
 *   makes them on each socket and carries them across sockets.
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
 * @returns The transport (`Transport`):
 *   - `connection`: the running connection machine.
 *   - `socket`: the reconnecting websocket.
 *   - `connectionProbe`: its running probe.
 *   - `clientOf(url, machine)`: the transport's client for the URL, its subscriptions on the machine's behalf.
 *   - `metrics$`: each second's measurements of the seat pool of the URL the socket connects to.
 *   - `warnings$`: the `only` subscriptions that endpoint will not carry, as they change.
 *   - `messagesPerSecond$`: each second's messages on the socket, in and out, by kind.
 */
export function websocketConnection<TOut, TIn, TClient, TSubscription>(
    environment: ReconnectingWebSocketConfig<TOut, TIn> & {
        heartbeat: WebSocketHeartbeat<TOut, TIn>;
        /** How the socket's text becomes a message. */
        decode: WebSocketDecode<TIn>;
        network: NetworkMachine;
        networkConnectionProbe: ConnectionProbeMachine;
        transport: PooledTransport<ReconnectingWebSocketSubject<TOut, TIn>, TIn, TClient, TSubscription>;
        /** Asks the socket for its chain, for a websocket that can be asked it; errors when it gets no answer. */
        askChain?: (socket: ReconnectingWebSocketSubject<TOut, TIn>, url: string) => Observable<string>;
        /** The chain the websocket should be on, for a websocket that can be asked it. */
        expectedChain?: string;
        /**
         * The chain's current slot or block, from its clock, which each subscription's lag is measured against
         * (default: none, for a websocket on no chain, such as Nori's; every lag is then unknown).
         */
        chainPosition$?: Observable<bigint>;
        /** How the websocket's protocol tells its messages apart, for counting them. */
        messageKinds: WebSocketMessageKinds<TOut, TIn>;
    }
) {
    const { decode, network, networkConnectionProbe, transport, heartbeat, askChain, expectedChain, chainPosition$, messageKinds } = environment;
    // Each graph's machine goes to its own subject, so its states are typed by its own graph; the socket follows either.
    const started$ = new ReplaySubject<RunningMachineSet<typeof WebSocketConnectionGraph.nodes, typeof WebSocketConnectionGraph.edges>>(1);
    const startedWithWrongNetwork$ = new ReplaySubject<RunningMachineSet<typeof WebSocketConnectionWithWrongNetworkGraph.nodes, typeof WebSocketConnectionWithWrongNetworkGraph.edges>>(1);
    const connection$ = merge(currentNode$(started$), currentNode$(startedWithWrongNetwork$));
    const timings = resolveHealthCheckTimings(environment);
    const socket = new ReconnectingWebSocketSubject(environment, decode, connection$);
    // A socket is one session of the pools.
    const pooled = pooledClients(
        socket,
        { url$: socket.url$, serving$: socket.serving$, closes$: socket.channel.closes$, received$: socket.channel.received$ },
        transport,
        networkConnectionProbe,
        chainPosition$
    );

    const connectionProbe = createWebSocketConnectionProbeMachine(socket, heartbeat, heartbeat.timeoutMs ?? timings.healthCheckTimeoutMs);
    // The websocket's chain, for one that can be asked it: the chain of the URL its socket connects to on each attempt
    // to connect, each entry into `connecting`, asked over the socket, each request timing out from when it is sent.
    const attempt$ = connection$.pipe(
        filter(isNode('connecting')),
        withLatestFrom(socket.url$),
        map(([, url]) => url)
    );
    const chain$ =
        askChain === undefined
            ? undefined
            : rpcChain(attempt$, connectionProbe, (url) =>
                  askChain(socket, url).pipe(
                      timeout({
                          first: timings.healthCheckTimeoutMs,
                          with: () => throwError(() => new Error(`${url} did not answer within ${timings.healthCheckTimeoutMs}ms.`)),
                      })
                  )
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
        map(([[checking, failed], , url, socketFailedAt]) => ({
            socketFailed:
                checking.node === 'checking' &&
                (checking.data.transportFailure !== undefined || socketFailedAt >= checking.data.startedAt),
            error: `The websocket to ${url} failed: ${failed.node === 'disconnected' ? failed.data.reason : ''}`,
            url,
        }))
    );
    const probeFoundSocketFailed$ = probeCheckFailed$.pipe(
        filter(({ socketFailed }) => socketFailed),
        map(({ error, url }) => ({ error, url }))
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
        url$: socket.url$,
        socketOpen$: () => socket.socketOpen$(),
        connectionProbe,
        chain$,
        expectedChain,
        dropped$: merge(probeFoundSocketFailed$, socket.reconnectRequested$),
        retry$: socket.retry$,
        readFailed$: probeGotNoAnswer$,
        networkWentOffline$: network.state$.pipe(filter(isNode('offline'))),
        networkCameOnline$: network.state$.pipe(filter(isNode('online'))),
        overwhelmed$: socket.url$.pipe(switchMap((url) => pooled.overwhelmedOf(url))),
    };

    // The seat pool of a URL the socket leaves is released.
    const leaving = socket.url$.pipe(pairwise()).subscribe(([left]) => pooled.release(left, `The websocket moved on from ${left}.`));

    let connection;
    if (chain$ !== undefined) {
        connection = createWebSocketConnectionWithWrongNetworkMachine({ ...machineEnvironment, connection$: currentNode$(startedWithWrongNetwork$) })
            .close()
            .start('connecting');
        startedWithWrongNetwork$.next(connection);
        started$.complete();
    } else {
        connection = createWebSocketConnectionMachine({ ...machineEnvironment, connection$: currentNode$(started$) })
            .close()
            .start('connecting');
        started$.next(connection);
        startedWithWrongNetwork$.complete();
    }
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
            pooled.close();
            socket.end();
        });
    return {
        connection,
        socket,
        connectionProbe,
        clientOf: pooled.clientOf,
        /** Each second's measurements of the seat pool of the URL the socket connects to. */
        metrics$: socket.url$.pipe(switchMap((url) => pooled.metricsOf(url))),
        /** The `only` subscriptions the endpoint the socket connects to will not carry, as they change. */
        warnings$: socket.url$.pipe(switchMap((url) => pooled.warningsOf(url))),
        /** Each second's messages on the socket, in and out, by kind. */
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
    } satisfies Transport;
}

/** A websocket transport: its running connection machine, socket, probe and clients. */
export type WebSocketConnection<TOut, TIn, TClient, TSubscription> = ReturnType<
    typeof websocketConnection<TOut, TIn, TClient, TSubscription>
>;

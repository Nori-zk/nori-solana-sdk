import { distinctUntilChanged, filter, map, merge, type Observable, of, ReplaySubject, scan, startWith, switchMap, take, timer } from 'rxjs';
import { type NodeState, type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import { type NetworkGraph } from '../../network2.js';
import { rpcChain } from '../../chain/rpc2.js';
import { connectingChecks, connectionTransitions, type WrongNetworkCheck, wrongNetworkTransitions } from '../../connection.impl2.js';
import { connectionReadyOutcomesTransitions } from '../../connectionReadyOutcomes.impl2.js';
import { type ConnectionLoad, type GrantedRawClients, grantedRawClients, type GrantedTransport, type RawClientSettings } from './grants2.js';
import { SERVING_NODES } from '../../connection2.js';
import { pacedTransitions, probeFailedWhileOverwhelmed$ } from '../../pacedConnection.impl2.js';
import { currentNode$ } from '../../../../utils/machines.js';
import { type HealthCheckTimings, resolveHealthCheckTimings, retryDelayMs } from '../../healthCheckTimings2.js';
import { HttpConnectionGraph, type HttpConnectionState } from './httpConnection2.js';
import { createHttpConnectionProbeMachine, connectionUri } from '../../probe/probes/transports/httpProbe.impl2.js';
import { type ConnectionProbeMachine } from '../../probe/connectionProbe.impl2.js';
import { transportFailureCheckStarted$ } from '../../probe/connectionProbeOutcomes2.js';
import { isNode, nodeDataOnEntry$ } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions } from '@yaw-rx/ystate/operators';

/**
 * Everything outside the graph that an HTTP connection reacts to.
 *
 * @template TRawClient The transport's client.
 * @template TAnswer What the transport's requests answer with.
 */
export interface HttpConnectionEnvironment<TRawClient, TAnswer>
    extends HealthCheckTimings,
        WrongNetworkCheck {
    /** The endpoint's URLs, in the order they are tried. */
    urls: string[];
    /** The network machine went offline. */
    networkWentOffline$: Observable<NodeState<typeof NetworkGraph.nodes, 'offline'>>;
    /** The network machine came back online. */
    networkCameOnline$: Observable<NodeState<typeof NetworkGraph.nodes, 'online'>>;
    /** The connection's running probe: whether the RPC URL it is on is up. */
    connectionProbe: ConnectionProbeMachine;
    /** The transport's raw clients over the connection's grants, which every request to the endpoint goes through. */
    granted: GrantedRawClients<TRawClient, TAnswer>;
    /** The running machine's states, from `currentNode$`. */
    connection$: Observable<HttpConnectionState>;
}

/**
 * Implements the HTTP connection graph over its environment: `connecting` decided by its probe and its chain,
 * moving on to the next URL after each failed check, its probe and its chain while ready, retries with backoff
 * while waiting to retry or on the wrong network, going offline and back, and read failures.
 *
 * @param environment The URLs, the expected chain, the probe and the chain, the raw clients over the grants, the
 *   network's signals, the machine's own states and the timings.
 * @returns The implemented YState machine; `.close().start('connecting')` runs it.
 */
export function createHttpConnectionMachine<TRawClient, TAnswer>(environment: HttpConnectionEnvironment<TRawClient, TAnswer>) {
    const { urls, granted, connectionProbe, chain$, expectedChain } = environment;
    const timings = resolveHealthCheckTimings(environment);

    // Seconds in a row, while overwhelmed on one URL, in which every request sent was turned away; a second
    // with an answer starts it again. Kept while `rateChanged` moves the machine to `overwhelmed` again.
    const turnedAwayFor$: Observable<number> = environment.connection$.pipe(
        map((state) => (state.node === 'overwhelmed' ? state.data.uri : undefined)),
        distinctUntilChanged(),
        switchMap((uri) =>
            uri === undefined
                ? of(0)
                : granted.load$.pipe(
                      scan(
                          (seconds, { total, tooMany }) =>
                              total === 0 ? seconds : tooMany === total ? seconds + 1 : 0,
                          0
                      ),
                      startWith(0)
                  )
        ),
        heldAcrossTransitions({ replayLatest: true })
    );

    // On each entry into `connecting`, the probe forced and then the chain checked, of the URL chosen by how many
    // checks have failed in a row: each failure moves on to the next.
    const { probeChecked$, chainChecked$ } = connectingChecks({
        state$: environment.connection$,
        probe$: of(connectionProbe),
        chain$,
        expectedChain,
        uri$: (data) => of(urls[data.failedChecks % urls.length]),
    });

    return HttpConnectionGraph.implement({
        ...pacedTransitions({
            granted,
            state$: environment.connection$,
        }),
        ...connectionReadyOutcomesTransitions({
            connectionProbe$: of(connectionProbe),
            chain$,
            expectedChain,
            state$: environment.connection$,
        }),
        ...wrongNetworkTransitions({ chainChecked$, expectedChain }),
        ...connectionTransitions({
            probeChecked$,
            chainChecked$,
            expectedChain,
            readFailed$: merge(
                transportFailureCheckStarted$(connectionProbe),
                probeFailedWhileOverwhelmed$(connectionProbe, environment.connection$)
            ),
            networkWentOffline$: environment.networkWentOffline$,
            networkCameOnline$: environment.networkCameOnline$,
            state$: environment.connection$,
            timings,
        }),
        recheckDue: {
            $: () =>
                nodeDataOnEntry$(environment.connection$, 'wrongNetwork').pipe(
                    switchMap(({ failedChecks }) => timer(retryDelayMs(failedChecks, timings)))
                ),
            next: (_due, _dest, source) => ({ failedChecks: source.failedChecks }),
        },
        // With several URLs, one that has answered nothing for a check's timeout while turning everything away is left.
        turnedAwayTooLong: {
            $: () =>
                turnedAwayFor$.pipe(
                    filter((seconds) => urls.length > 1 && seconds * 1000 >= timings.healthCheckTimeoutMs),
                    take(1)
                ),
            // The URL checked is chosen by `failedChecks`: one past the URL left is the next one.
            next: (_seconds, _dest, source) => ({ failedChecks: urls.indexOf(source.uri) + 1 }),
        },
    });
}

/**
 * What `httpConnection` starts an HTTP connection with: everything but the machine itself, its states, its granted raw
 * clients, its probe and its chain; the transport they are made from; and how an RPC URL is asked for its chain.
 */
export interface HttpConnectionOptions<TRawClient, TAnswer> extends HealthCheckTimings {
    /** The endpoint's URLs, in the order they are tried. */
    urls: string[];
    /** The chain the endpoint should be on, as its chain check gives it. */
    expectedChain: string;
    /** The network machine went offline. */
    networkWentOffline$: Observable<NodeState<typeof NetworkGraph.nodes, 'offline'>>;
    /** The network machine came back online. */
    networkCameOnline$: Observable<NodeState<typeof NetworkGraph.nodes, 'online'>>;
    /** The transport its raw clients are made from. */
    transport: GrantedTransport<TRawClient, TAnswer>;
    /** Asks one RPC URL, through the raw client it is given, for its chain; errors when it cannot be reached. */
    askChain: (rawClient: TRawClient) => Observable<string>;
}

/**
 * A running HTTP connection machine, its raw clients the transport's.
 *
 * @template TRawClient The transport's raw client.
 */
export interface HttpConnection<TRawClient> extends RunningMachineSet<typeof HttpConnectionGraph.nodes, typeof HttpConnectionGraph.edges> {
    /** The connection's checks, each one shown as it happens. */
    connectionProbe: ConnectionProbeMachine;
    /** The transport's own raw client for the tenant machine, each time the connection is `ready` or `overwhelmed`, every request of which takes the tenant machine's turn. */
    rawClient$: (tenantMachine: RunningMachine) => Observable<TRawClient>;
    /** Each second's count at the URL the connection is at, and the rate after it. */
    load$: Observable<ConnectionLoad>;
}

/**
 * Starts an HTTP connection machine at `connecting`, with its probe and its chain.
 *
 * @param environment Everything but the machine itself, its states, its granted raw clients, its probe and its chain,
 *   which it is given here; the transport they are made from; and how an RPC URL is asked for its chain.
 * @returns The running machine, with:
 *   - `connectionProbe`: its running probe (`createHttpConnectionProbeMachine`).
 *   - `rawClient$(tenantMachine)`: the transport's own raw client each time the connection serves, every request of
 *     which takes the tenant machine's turn.
 *   - `load$`: each second's count of the requests to the endpoint, and the rate after it.
 */
export function httpConnection<TRawClient, TAnswer>(environment: HttpConnectionOptions<TRawClient, TAnswer>): HttpConnection<TRawClient> {
    const started$ = new ReplaySubject<RunningMachineSet<typeof HttpConnectionGraph.nodes, typeof HttpConnectionGraph.edges>>(1);
    const machine$ = new ReplaySubject<RunningMachine>(1);
    const connection$ = currentNode$(started$);
    // The grants follow the URL the connection is at: each attempt's, then the one it serves.
    const granted = grantedRawClients(
        environment.transport,
        connection$.pipe(
            map((state) => connectionUri(state, environment.urls)),
            distinctUntilChanged()
        ),
        environment.quietSecondsToLift
    );
    const timings = resolveHealthCheckTimings(environment);

    // The RPC URL the connection is at asked for its chain, on the connection's own turns; each request times out from
    // when it is sent.
    const askChain = (settings: RawClientSettings): Observable<string> =>
        machine$.pipe(
            take(1),
            switchMap((tenantMachine) => granted.rawClient$(tenantMachine, settings).pipe(take(1))),
            switchMap((rawClient) => environment.askChain(rawClient))
        );
    // The connection's probe: its checks of the URL it is on, from every request sent there. Its test query asks the
    // chain on its own, never joining an identical request, so its answer answers it.
    const connectionProbe = createHttpConnectionProbeMachine({
        urls: environment.urls,
        connection$,
        reachabilityEvidence: granted.reachabilityEvidence,
        testQuery: (timeoutMs) => askChain({ timeoutMs, joinsIdenticalRequests: false }),
        intervalMs: timings.healthCheckIntervalMs,
        timeoutMs: timings.healthCheckTimeoutMs,
    });
    // The connection's chain: the chain of the RPC URL of each attempt to connect, each entry into `connecting`.
    const chain$ = rpcChain(
        connection$.pipe(
            filter(isNode('connecting')),
            map((state) => connectionUri(state, environment.urls))
        ),
        connectionProbe,
        () => askChain({ timeoutMs: timings.healthCheckTimeoutMs })
    );

    const running = createHttpConnectionMachine({
        ...environment,
        granted,
        connection$,
        connectionProbe,
        chain$,
    })
        .close()
        .start('connecting');
    started$.next(running);
    machine$.next(running);

    // The URL the connection serves, as it changes.
    const servedUri$ = connection$.pipe(
        filter((state) => state.node === 'ready' || state.node === 'overwhelmed'),
        map(({ data }) => data.uri),
        distinctUntilChanged()
    );
    // Requests still waiting at a URL the connection left are never sent there: they fail as not reaching the node,
    // and their reads run again on the URL it serves now.
    const leaving = servedUri$
        .pipe(
            scan<string, { left?: string; now?: string }>(({ now }, uri) => ({ left: now, now: uri }), {})
        )
        .subscribe(({ left }) => {
            if (left !== undefined) granted.release(left, 'the connection moved on from its URL.');
        });
    // The grants and the probe end with the machine.
    running.status$
        .pipe(
            filter((status) => status !== 'running'),
            take(1)
        )
        .subscribe(() => {
            leaving.unsubscribe();
            connectionProbe.stop();
            granted.stop();
        });
    return Object.assign(running, {
        connectionProbe,
        rawClient$: (tenantMachine: RunningMachine): Observable<TRawClient> =>
            connection$.pipe(
                filter((state) => SERVING_NODES.includes(state.node)),
                switchMap(() => granted.rawClient$(tenantMachine).pipe(take(1)))
            ),
        load$: granted.load$,
    });
}

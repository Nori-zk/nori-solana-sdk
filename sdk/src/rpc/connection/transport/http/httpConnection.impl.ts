import {
    distinctUntilChanged,
    filter,
    map,
    merge,
    type Observable,
    of,
    ReplaySubject,
    scan,
    startWith,
    switchMap,
    take,
    timer,
} from 'rxjs';
import { type RunningMachine } from '@yaw-rx/ystate';
import { type ConnectionChain } from '../../chain/chain.js';
import { rpcChain } from '../../chain/rpc.js';
import { connectingChecks, connectionTransitions, wrongNetworkTransitions } from '../../connection.impl.js';
import { connectionReadyOutcomesTransitions } from '../../connectionReadyOutcomes.impl.js';
import { type GrantedClients, grantedClients, type GrantedTransport } from './grants.js';
import { pacedTransitions, probeFailedWhileOverwhelmed$ } from '../../pacedConnection.impl.js';
import { currentNode$, type StartedMachine } from '../../../../utils/machines.js';
import { type HealthCheckTimings, resolveHealthCheckTimings, retryDelayMs } from '../../healthCheckTimings.js';
import { HttpConnectionGraph, type HttpConnectionState } from './httpConnection.js';
import { createHttpConnectionProbeMachine, urlOf } from '../../probe/probes/transports/httpProbe.impl.js';
import { type ConnectionProbeMachine } from '../../probe/connectionProbe.impl.js';
import { transportFailureCheckStarted$ } from '../../probe/connectionProbeOutcomes.js';
import { nodeDataOnEntry$ } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions } from '@yaw-rx/ystate/operators';

/** Everything outside the graph that an HTTP connection reacts to. */
export interface HttpConnectionEnvironment<TClient> extends HealthCheckTimings {
    /** The endpoint's URLs, in the order they are tried. */
    urls: string[];
    /** The chain the endpoint should be on, as its chain check gives it: a chain id, or a genesis hash. */
    expectedChain: string;
    /** The network machine went offline. */
    networkWentOffline$: Observable<unknown>;
    /** The network machine came back online. */
    networkCameOnline$: Observable<unknown>;
    /** The connection's running probe: whether the RPC URL it is on is up. */
    connectionProbe: Pick<ConnectionProbeMachine, 'state$' | 'checkNow'>;
    /** The connection's chain: the chain of the RPC URL it is on. */
    chain$: ConnectionChain;
    /** The transport's clients over the connection's grants, which every request to the endpoint goes through. */
    granted: GrantedClients<TClient>;
    /** The owner is closing the connection. */
    close$: Observable<unknown>;
    /** The running machine's states, from `currentNode$`. */
    connection$: Observable<HttpConnectionState>;
}

/**
 * Implements the HTTP connection graph over its environment: `connecting` decided by its probe and its chain,
 * moving on to the next URL after each failed check, its probe and its chain while ready, retries with backoff
 * while waiting to retry or on the wrong network, going offline and back, read failures and closing.
 *
 * @param environment The URLs, the expected chain, the probe and the chain, the clients over the grants, the
 *   network and close signals, the machine's own states and the timings.
 * @returns The implemented YState machine; `.close().start('connecting')` runs it.
 */
export function createHttpConnectionMachine<TClient>(environment: HttpConnectionEnvironment<TClient>) {
    const { urls, granted, connectionProbe, chain$, expectedChain } = environment;
    const timings = resolveHealthCheckTimings(environment);

    // Seconds in a row, while overwhelmed on one URL, in which every request sent was turned away; a second
    // with an answer starts it again. Kept while `rateChanged` moves the machine to `overwhelmed` again.
    const turnedAwayFor$: Observable<number> = environment.connection$.pipe(
        map((state) => (state.node === 'overwhelmed' ? state.data.url : undefined)),
        distinctUntilChanged(),
        switchMap((url) =>
            url === undefined
                ? of(0)
                : granted.loadOf(url).pipe(
                      scan(
                          (seconds, { total, tooMany }) =>
                              total === 0 ? seconds : tooMany === total ? seconds + 1 : 0,
                          0
                      ),
                      startWith(0)
                  )
        ),
        heldAcrossTransitions<number>({ replayLatest: true })
    );

    // On each entry into `connecting`, the probe forced and then the chain checked, of the URL chosen by how many
    // checks have failed in a row: each failure moves on to the next.
    const { probeChecked$, chainChecked$ } = connectingChecks({
        state$: environment.connection$,
        probe$: of(connectionProbe),
        chain$,
        expectedChain,
        url$: (data) => of(urls[(data as { failedChecks: number }).failedChecks % urls.length]),
    });

    return HttpConnectionGraph.implement({
        ...pacedTransitions<{ url: string; checkedAt: number }>({
            granted,
            state$: environment.connection$,
        }),
        ...connectionReadyOutcomesTransitions<object>({
            connectionProbe$: of(connectionProbe),
            chain$,
            expectedChain,
            state$: environment.connection$,
            carry: () => ({}),
        }),
        ...wrongNetworkTransitions<object>({ chainChecked$, expectedChain, carry: () => ({}) }),
        ...connectionTransitions<object>({
            probeChecked$,
            chainChecked$,
            expectedChain,
            readFailed$: merge(
                transportFailureCheckStarted$(connectionProbe),
                probeFailedWhileOverwhelmed$(connectionProbe, environment.connection$)
            ),
            networkWentOffline$: environment.networkWentOffline$,
            networkCameOnline$: environment.networkCameOnline$,
            close$: environment.close$,
            state$: environment.connection$,
            timings,
            carry: () => ({}),
        }),
        recheckDue: {
            $: () =>
                nodeDataOnEntry$<HttpConnectionState, 'wrongNetwork'>(environment.connection$, 'wrongNetwork').pipe(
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
            next: (_seconds, _dest, source) => ({ failedChecks: urls.indexOf(source.url) + 1 }),
        },
    });
}

/**
 * Starts an HTTP connection machine at `connecting`, with its probe and its chain.
 *
 * @param environment Everything but the machine itself, its states, its granted clients, its probe and its chain,
 *   which it is given here; the transport they are made from; and how an RPC URL is asked for its chain.
 * @returns The running machine, with:
 *   - `connectionProbe`: its running probe (`createHttpConnectionProbeMachine`).
 *   - `clientOf(url, subscriber)`: the transport's client for the URL, every request of which takes the subscriber's turn.
 *   - `load$`: each second's count of the requests to the endpoint, and the rate after it.
 */
export function httpConnection<TClient>(
    environment: Omit<HttpConnectionEnvironment<TClient>, 'connection$' | 'granted' | 'connectionProbe' | 'chain$'> & {
        transport: GrantedTransport<TClient>;
        /** Asks one RPC URL, through the client it is given, for its chain; errors when it cannot be reached. */
        askChain: (client: TClient, url: string) => Observable<string>;
    }
) {
    const started$ = new ReplaySubject<StartedMachine<HttpConnectionState>>(1);
    const machine$ = new ReplaySubject<RunningMachine>(1);
    const granted = grantedClients(environment.transport, environment.quietSecondsToLift);
    const connection$ = currentNode$(started$);
    const timings = resolveHealthCheckTimings(environment);

    // An RPC URL asked for its chain, on the connection's own turns; each request times out from when it is sent.
    const askChain = (url: string, timeoutMs: number, joinsIdenticalRequests?: boolean): Observable<string> =>
        machine$.pipe(
            take(1),
            switchMap((machine) =>
                environment.askChain(granted.clientOf(url, machine, timeoutMs, joinsIdenticalRequests), url)
            )
        );
    // The connection's probe: its checks of the URL it is on, from every request sent there. Its test query asks the
    // chain on its own, never joining an identical request, so its answer answers it.
    const connectionProbe = createHttpConnectionProbeMachine({
        urls: environment.urls,
        connection$,
        evidenceOf: granted.evidenceOf,
        testQuery: (url, timeoutMs) => askChain(url, timeoutMs, false),
        intervalMs: timings.healthCheckIntervalMs,
        timeoutMs: timings.healthCheckTimeoutMs,
    });
    // The connection's chain: the chain of the RPC URL of each attempt to connect, each entry into `connecting`.
    const chain$ = rpcChain(
        connection$.pipe(
            filter((state) => state.node === 'connecting'),
            map((state) => urlOf(state, environment.urls))
        ),
        connectionProbe,
        (url) => askChain(url, timings.healthCheckTimeoutMs)
    );

    const running = createHttpConnectionMachine<TClient>({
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
    const servedUrl$ = connection$.pipe(
        filter((state) => state.node === 'ready' || state.node === 'overwhelmed'),
        map(({ data }) => data.url),
        distinctUntilChanged()
    );
    // Requests still waiting at a URL the connection left are never sent there: they fail as not reaching the node,
    // and their reads run again on the URL it serves now.
    const leaving = servedUrl$
        .pipe(
            scan<string, { left?: string; now?: string }>(({ now }, url) => ({ left: now, now: url }), {})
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
            granted.close();
        });
    return Object.assign(running, {
        /** The connection's checks, each one shown as it happens. */
        connectionProbe,
        clientOf: granted.clientOf,
        /** Each second's count at the URL the connection serves, and the rate after it. */
        load$: servedUrl$.pipe(switchMap((url) => granted.loadOf(url))),
    });
}

/** A running HTTP connection machine, its clients the transport's. */
export type HttpConnection<TClient> = ReturnType<typeof httpConnection<TClient>>;

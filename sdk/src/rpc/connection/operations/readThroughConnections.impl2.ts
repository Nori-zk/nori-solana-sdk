import {
    combineLatest,
    defaultIfEmpty,
    defer,
    distinctUntilChanged,
    filter,
    map,
    merge,
    NEVER,
    type Observable,
    of,
    ReplaySubject,
    scan,
    share,
    skip,
    startWith,
    Subject,
    switchMap,
    take,
    takeUntil,
    timer,
    catchError,
} from 'rxjs';
import {
    type IncidenceGraphSetMixin,
    type NodeData,
    type ResolveNodeData,
    type RunningMachine,
    type RunningMachineSet,
    type SourceNodeData,
    type StateUnion,
} from '@yaw-rx/ystate';
import { isNode, nodeDataOnEntry$ } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions } from '@yaw-rx/ystate/operators';
import { currentNode$ } from '../../../utils/machines.js';
import { messageOf } from '../../../utils/messageOf.js';
import { streamHas } from '../../../utils/streams.js';
import { type ApiMethodTransportSupport, type RequestTransport } from '../apiMethodTransportSupport2.js';
import { ConnectionNotReadyError, type TransportState } from '../connectionNotReady2.js';
import { type ConnectorWithReads } from '../connections2.js';
import { type HealthCheckTimings, resolveHealthCheckTimings, retryDelayMs } from '../healthCheckTimings2.js';
import { type readThroughConnectionsOf } from './readThroughConnections2.js';

/** How long a failed read waits before reading again. */
export interface ReadRetryBackoff {
    retryBackoff?: HealthCheckTimings['retryBackoff'];
}

/** What the read machine's states carry beyond the reading graph's own data. */
const READ_FIELDS = ['failedReads', 'waitingOn', 'error'] as const;

/**
 * A state's data without what the read machine adds to it: the reading graph's own data.
 *
 * @param data A state's data.
 * @returns The data, without `failedReads`, `waitingOn` and `error`.
 */
function ownDataOf<TData extends object>(data: unknown): TData {
    // CHECKME: two casts, kept on purpose for now. The graph spreads the reading graph's data in among the read
    // machine's own fields (`{ ...data, failedReads, waitingOn, error }`), and ystate hands a handler its source as
    // `SourceNodeData`, which for a graph generic over `TData` is `Widen<TData & {...}>`: a deferred type that cannot be
    // turned back into `TData` without one. Removing them needs the reading graph's data under one field, or ystate
    // handing a generic graph's source as written, as `ReturnedNodeData` already does for what a handler returns.
    const own = { ...(data as Record<string, unknown>) };
    for (const field of READ_FIELDS) delete own[field];
    return own as TData;
}

/**
 * `refreshOn` for a trigger with no starting point to wait for (a timer, a
 * signal, a wallet event, or `NEVER`): following at once, a refresh due at
 * each emission.
 *
 * @param trigger$ What makes a refresh due.
 * @returns The trigger, as `refreshOn` takes it.
 */
export const dueOn = <T>(trigger$: Observable<T>): Observable<T | undefined> => trigger$.pipe(startWith(undefined));

/** How one read through a connector came back: its value, or what it failed with. */
export type ConnectedRead<T> = { outcome: 'succeeded'; value: T } | { outcome: 'failed'; error: unknown };

/**
 * A push turned into the value, or what turning it failed with: a push that
 * cannot be the value (an account that is not the program's) makes a
 * refresh due, and the read finds what it is.
 */
type PushedValue<TData> = { value: TData } | { error: unknown };

/**
 * Turns a push into the value.
 *
 * @param value How a push is the value, given the data it replaces.
 * @param pushed The push.
 * @param previous The data it replaces.
 * @returns The value, or what turning the push into it failed with.
 */
function pushedValueOf<TPush, TPrevious, TData>(
    value: (pushed: TPush, previous: TPrevious) => TData,
    pushed: TPush,
    previous: TPrevious
): PushedValue<TData> {
    try {
        return { value: value(pushed, previous) };
    } catch (error) {
        return { error };
    }
}

/**
 * Whether a transport tried for a request served, and the request got no response.
 *
 * @param tried The transport tried.
 * @returns `true` when it got no response.
 */
const gotNoResponse = <TTransportName extends string>(tried: TransportState<TTransportName>): boolean => 'noResponse' in tried;

/** The nodes and edges of a graph built with `readThroughConnectionsOf`, holding `TData`. */
type ReadThroughShape<TData extends NodeData> = ReturnType<typeof readThroughConnectionsOf<TData>>;

/** The nodes of a graph built with `readThroughConnectionsOf`, holding `TData`. */
type ReadThroughNodes<TData extends NodeData> = ReadThroughShape<TData>['nodes'];

/**
 * What a graph built with `readThroughConnectionsOf` reads, through which connector, and when it reads again:
 * `TData` is what a read returns, `TPrevious` the data it reads from, the shape of the graph's `current` node, `TPush`
 * what each push of `pushedBy` carries.
 *
 * @template TRequestKind The kinds of request the connector's reads have.
 * @template TClients The client a read of each kind is given.
 * @template TTransport The transports the connector was configured with.
 * @template TKind The kind of request this read is.
 */
export interface ReadThroughConnectionsOptions<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TData extends NodeData,
    TPrevious extends NodeData = TData,
    TPush = never,
> {
    /** The connector the read goes through. */
    connector: ConnectorWithReads<TRequestKind, TClients, TTransport>;
    /** The connector's name in the connections: what the machine waits on (`waitingOn`) while it cannot serve the read. */
    name: string;
    /** The kind of request the read is. */
    kind: TKind;
    /**
     * The API method's transport support: which transports its reads may go through, and which first, applied to
     * the connector's order.
     */
    support: ApiMethodTransportSupport<TRequestKind, TTransport>;
    /** The machine's states, from `currentNode$`. */
    state$: Observable<StateUnion<ReadThroughNodes<TPrevious>>>;
    /** The running machine, once started: the tenant machine its reads take their turns at the endpoints as. */
    started$: Observable<RunningMachine>;
    /**
     * The read, given the kind's client, the data the state holds (the previous value; the defaults on a first read)
     * and whether it is `loading` or `refreshing`.
     */
    read: (client: TClients[TKind], previous: TPrevious, node: 'loading' | 'refreshing') => Observable<TData>;
    /**
     * When the value is due to be read again, given the data a read reads
     * from; followed from before each read starts. Its first emission says
     * it is following (a chain trigger once its starting block is known), and
     * the read waits for it; each later one says a refresh is due. One that
     * emits once and never again keeps the value for good.
     */
    refreshOn: (value: TData) => Observable<unknown>;
    /**
     * How the value is pushed, for a value a subscription's pushes carry (an
     * account's data): `pushes` gives each push, and `value` turns one into
     * the value, given the data it replaces. A push in `current` is the new
     * value (`valuePushed`); `refreshOn` then gives only the gaps between
     * pushes, which are read. A push while the value is read may be newer
     * than what the read brings, so it makes a refresh due once the read
     * lands (default: none; every change is read).
     */
    pushedBy?: {
        pushes: () => Observable<TPush>;
        value: (pushed: TPush, previous: TPrevious) => TData;
    };
    /** How long a failed read waits before reading again. */
    backoff?: ReadRetryBackoff;
    /** Reads again now, while failed. */
    retry$: Subject<void>;
}

/**
 * The transitions of a graph built with `readThroughConnectionsOf`: one
 * shared read per entry into `loading` or `refreshing`, through its
 * connector; waiting while the connector cannot serve it; reading again
 * after a wait that doubles with each failure in a row; and a refresh when
 * `refreshOn` emits. Spread into the graph's `implement`, next to its own
 * transitions.
 *
 * - The read bringing a value is `valueArrived`.
 * - The connector being unable to serve the read, before it starts or while
 *   it runs, is `connectionLost`, and so is a read that failed for its
 *   transports when, checked again, the connector still cannot.
 * - A read that failed for its transports when, checked again, the connector
 *   can is `readFailedOnHealthyConnection`: the read itself is the problem.
 * - Any other failure is `readFailed`.
 *
 * @param options What the graph reads, through which connector, and when it reads again.
 * @returns
 *   - `transitions`: the transitions, by name.
 *   - `read$`: the shared read, for a graph's own transitions on it.
 */
export function readThroughConnectionsTransitions<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TData extends NodeData,
    TPrevious extends NodeData = TData,
    TPush = never,
>(options: ReadThroughConnectionsOptions<TRequestKind, TClients, TTransport, TKind, TData, TPrevious, TPush>) {
    const { connector, name, kind, support, state$, read, refreshOn, pushedBy, retry$ } = options;
    const timings = resolveHealthCheckTimings(options.backoff ?? {});
    const waitingOn = [name];

    // Whether the connector can serve the read, as it changes; a transport re-checking itself after a failed request
    // counts as able when `whileConnecting`.
    const readable$ = (whileConnecting: boolean) => connector.readable$(kind, whileConnecting, support);
    // Once the connector can serve the read: at once if it already can.
    const ready$ = readable$(false).pipe(
        filter((usable) => usable),
        take(1)
    );

    // `refreshOn`, followed from before each read starts, given the data the
    // read reads from: its first emission says it is following, and any later
    // one that a refresh is due. It is followed through the read and the
    // `current` after it, until the next read, so a change while reading is
    // not missed. A machine started in `current`, with a value it was given,
    // follows it from the start.
    //
    // With `pushedBy`, a push while the value is read may be newer than what the read brings, so it makes a refresh
    // due once the read lands; once the machine is `current`, a push is the value itself (`valuePushed`).
    const pushedDuringRead$ = (): Observable<boolean> =>
        pushedBy === undefined
            ? of(false)
            : pushedBy.pushes().pipe(
                  takeUntil(state$.pipe(filter(isNode('current')))),
                  map(() => true),
                  startWith(false)
              );
    const sinceRead$ = state$.pipe(
        filter(({ node }, index) => node === 'loading' || node === 'refreshing' || (index === 0 && node === 'current')),
        switchMap(({ data }) =>
            combineLatest([
                refreshOn(ownDataOf<TData>(data)).pipe(
                    scan((emitted) => emitted + 1, 0),
                    startWith(0)
                ),
                pushedDuringRead$(),
            ]).pipe(map(([emitted, pushed]) => ({ following: emitted > 0, due: emitted > 1 || (emitted > 0 && pushed) })))
        ),
        heldAcrossTransitions({ replayLatest: true })
    );
    // `refreshOn` following, once, from the entry into `loading` or `refreshing` that subscribes it.
    const following$ = () =>
        sinceRead$.pipe(
            filter(({ following }) => following),
            take(1)
        );

    // The edges of `loading` and `refreshing` share one read per entry into either, started once `refreshOn` is
    // following and the connector can serve it: how it came back, from the read itself.
    const read$: Observable<ConnectedRead<TData>> = merge(
        state$.pipe(filter(isNode('loading'))),
        state$.pipe(filter(isNode('refreshing')))
    ).pipe(
        switchMap(({ node: at, data }) => {
            const previous = ownDataOf<TPrevious>(data);
            return following$().pipe(
                switchMap(() => ready$),
                switchMap(() => options.started$.pipe(take(1))),
                switchMap((tenantMachine) =>
                    defer(() => connector.read$(kind, tenantMachine, (client) => read(client, previous, at), support)).pipe(
                        take(1),
                        map((value): ConnectedRead<TData> => ({ outcome: 'succeeded', value })),
                        catchError((error: unknown): Observable<ConnectedRead<TData>> => of({ outcome: 'failed', error }))
                    )
                )
            );
        }),
        share()
    );
    // Per entry into `loading` or `refreshing`, the connector unable to serve the read: before it starts; then, while it
    // runs, as it stops being able to, a transport re-checking itself after a failed request counting as able. Nothing
    // once the read has come back.
    const lostBeforeOrWhileReading$: Observable<string[]> = state$.pipe(
        filter(({ node }) => node === 'loading' || node === 'refreshing'),
        switchMap(() =>
            merge(
                readable$(false).pipe(takeUntil(following$())),
                following$().pipe(switchMap(() => readable$(true)))
            ).pipe(
                filter((usable) => !usable),
                map(() => waitingOn),
                takeUntil(read$),
                take(1)
            )
        ),
        share()
    );
    // Each read that failed for its transports: every transport tried could not serve it.
    const failedForConnections$ = read$.pipe(
        filter((answered) => answered.outcome === 'failed'),
        map(({ error }) => error),
        filter((error) => error instanceof ConnectionNotReadyError),
        share()
    );
    // A read whose transports could not serve it, none of them because a request got no response.
    const notServed$: Observable<string[]> = failedForConnections$.pipe(
        filter((error) => !error.notReady.some(gotNoResponse)),
        map(() => waitingOn)
    );
    // A read some of whose transports got no response, with whether the connector can serve a read once its probes
    // have checked its transports again.
    const recheckedAfterNoResponse$ = failedForConnections$.pipe(
        filter((error) => error.notReady.some(gotNoResponse)),
        switchMap((error) =>
            connector.connectionProbes$.pipe(
                take(1),
                // A probe that stopped ends its check without an outcome: its connection was stopped.
                switchMap((probes) => combineLatest(probes.map((probe) => probe.checkNow().pipe(defaultIfEmpty(undefined))))),
                defaultIfEmpty([]),
                take(1),
                switchMap(() => readable$(false).pipe(take(1))),
                map((usable) => ({ error, usable }))
            )
        ),
        share()
    );
    // A failed read waits before reading again, doubling with each one in a row.
    const retryDue$ = merge(
        nodeDataOnEntry$(state$, 'failedWhileLoading'),
        nodeDataOnEntry$(state$, 'failedWhileRefreshing')
    ).pipe(
        take(1),
        switchMap((data) => timer(retryDelayMs(data.failedReads, timings)))
    );
    // Each push while the value is held, turned into the value, given the data it replaces.
    const pushedValues$ = (data: object): Observable<PushedValue<TData>> =>
        pushedBy === undefined
            ? NEVER
            : pushedBy.pushes().pipe(map((pushed) => pushedValueOf(pushedBy.value, pushed, ownDataOf<TPrevious>(data))));
    // A refresh is due once one came due since the read that brought the value, or a push could not be the value.
    const refreshDue$ = nodeDataOnEntry$(state$, 'current').pipe(
        switchMap((data) =>
            merge(
                sinceRead$.pipe(filter(({ due }) => due)),
                pushedValues$(data).pipe(filter((pushed) => 'error' in pushed))
            )
        ),
        take(1)
    );

    type Nodes = ReadThroughNodes<TPrevious>;
    const transitions = {
        // The read brought a value.
        valueArrived: {
            $: () => read$.pipe(filter(streamHas('outcome', 'succeeded'))),
            next: ({ value }: { value: TData }) => value,
        },
        refreshDue: {
            $: () => refreshDue$,
            next: (_due: unknown, _dest: ResolveNodeData<Nodes, 'refreshing'>, source: SourceNodeData<Nodes, 'current'>) => ({
                ...ownDataOf<TData>(source),
                failedReads: 0,
            }),
        },
        // Each push while the value is held is the new value, given the data it replaces.
        valuePushed: {
            $: () =>
                nodeDataOnEntry$(state$, 'current').pipe(
                    switchMap((data) =>
                        pushedValues$(data).pipe(
                            filter((pushed) => 'value' in pushed),
                            map(({ value }) => value)
                        )
                    )
                ),
            next: (value: TData) => value,
        },
        // The connector cannot serve the read: before it starts, while it runs, or, once it failed for its
        // transports, still after they are checked again.
        connectionLost: {
            $: () =>
                merge(
                    lostBeforeOrWhileReading$,
                    notServed$,
                    recheckedAfterNoResponse$.pipe(
                        filter(({ usable }) => !usable),
                        map(() => waitingOn)
                    )
                ),
            next: (
                lostOn: string[],
                _dest: ResolveNodeData<Nodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>,
                source: SourceNodeData<Nodes, 'loading' | 'refreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
                waitingOn: lostOn,
            }),
        },
        // The read failed for its transports, and, checked again, the connector can serve it: the read itself failed.
        readFailedOnHealthyConnection: {
            $: () =>
                recheckedAfterNoResponse$.pipe(
                    filter(({ usable }) => usable),
                    map(({ error }) => messageOf(error))
                ),
            next: (
                error: string,
                _dest: ResolveNodeData<Nodes, 'failedWhileLoading' | 'failedWhileRefreshing'>,
                source: SourceNodeData<Nodes, 'loading' | 'refreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads + 1,
                error,
            }),
        },
        // The read failed in any other way.
        readFailed: {
            $: () =>
                read$.pipe(
                    filter((answered) => answered.outcome === 'failed'),
                    map(({ error }) => error),
                    filter((error) => !(error instanceof ConnectionNotReadyError)),
                    map((error) => messageOf(error))
                ),
            next: (
                error: string,
                _dest: ResolveNodeData<Nodes, 'failedWhileLoading' | 'failedWhileRefreshing'>,
                source: SourceNodeData<Nodes, 'loading' | 'refreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads + 1,
                error,
            }),
        },
        // With one connector, what the machine waits on changes only when the connector, able again, is lost again.
        connectionsChanged: {
            $: () =>
                readable$(false).pipe(
                    distinctUntilChanged(),
                    skip(1),
                    filter((usable) => !usable),
                    map(() => waitingOn)
                ),
            next: (
                lostOn: string[],
                _dest: ResolveNodeData<Nodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>,
                source: SourceNodeData<Nodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
                waitingOn: lostOn,
            }),
        },
        connectionRestored: {
            $: () => ready$,
            next: (
                _restored: unknown,
                _dest: ResolveNodeData<Nodes, 'loading' | 'refreshing'>,
                source: SourceNodeData<Nodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
            }),
        },
        retryDue: {
            $: () => retryDue$,
            next: (
                _due: unknown,
                _dest: ResolveNodeData<Nodes, 'loading' | 'refreshing'>,
                source: SourceNodeData<Nodes, 'failedWhileLoading' | 'failedWhileRefreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
            }),
        },
        retry: {
            $: () => retry$,
            next: (
                _retry: unknown,
                _dest: ResolveNodeData<Nodes, 'loading' | 'refreshing'>,
                source: SourceNodeData<Nodes, 'failedWhileLoading' | 'failedWhileRefreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
            }),
        },
    };
    return { transitions, read$ };
}

/** What a machine on `readThroughConnectionsOf` reads, through which connector, and when it reads again. */
export interface ReadThroughConnectionsMachineOptions<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TData extends NodeData,
    TPush = never,
> extends Omit<ReadThroughConnectionsOptions<TRequestKind, TClients, TTransport, TKind, TData, TData, TPush>, 'state$' | 'started$' | 'retry$'> {
    /** Running machines this one owns, e.g. the chain changes machine its `refreshOn` gates on; its `stop()` stops them too. */
    owns?: RunningMachineSet[];
}

/**
 * Starts a machine on a graph built with `readThroughConnectionsOf` alone:
 * implemented with `readThroughConnectionsTransitions`, closed and started
 * in `loading`.
 *
 * `TData` is the graph's own data, inferred from the graph: the read and the
 * refresh are checked against it at each call.
 *
 * @param graph The graph.
 * @param options What it reads, through which connector, and when it reads again.
 * @returns The running machine, whose `current` carries the value, with
 *   `read$`, its shared read: how each read came back, the value as the read gave it;
 *   `retry()`, which reads again now, without waiting, while failed, and
 *   `stop()`, which stops it and the machines it owns.
 */
export function startReadThroughConnectionsMachine<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TData extends NodeData,
    TPush = never,
>(
    graph: IncidenceGraphSetMixin<ReadThroughNodes<TData>, ReadThroughShape<TData>['edges']>,
    options: ReadThroughConnectionsMachineOptions<TRequestKind, TClients, TTransport, TKind, NoInfer<TData>, TPush>
) {
    const retry$ = new Subject<void>();
    const started$ = new ReplaySubject<RunningMachineSet<ReadThroughNodes<TData>, ReadThroughShape<TData>['edges']>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    const { transitions, read$ } = readThroughConnectionsTransitions({
        ...options,
        state$: currentNode$(started$),
        started$: running$,
        retry$,
    });

    const machine = graph.implement(transitions).close().start('loading');
    started$.next(machine);
    running$.next(machine);

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = machine;
    return Object.assign(machine, {
        read$,
        retry: () => retry$.next(),
        stop: () => {
            stop();
            for (const owned of options.owns ?? []) owned.stop();
        },
    });
}

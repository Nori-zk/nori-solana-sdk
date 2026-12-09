import {
    combineLatest,
    concat,
    concatMap,
    filter,
    map,
    merge,
    NEVER,
    type Observable,
    of,
    ReplaySubject,
    scan,
    share,
    startWith,
    Subject,
    switchMap,
    take,
    takeUntil,
    throwError,
    timer,
    toArray,
} from 'rxjs';
import { type ApiMethodTransportSupport } from '../apiMethodTransportSupport.js';
import {
    bothReady$,
    checkTransportSupport,
    type ConnectedRead,
    type ConnectedReadClients,
    gotNoResponse,
    needOf,
    notReady$,
    notReadyAfterRecheck$,
    unusableRpcConnections$,
    type RpcConnection,
    readThroughConnections$,
    waitingOnChanged$,
} from '../../../proofRequest/connectedRead.js';
import { ConnectionNotReadyError } from '../connectionNotReady.js';
import { type ChainConnections } from '../connections.js';
import {
    type AnyIncidenceMachine,
    type EdgeDef,
    type IncidenceGraphSetMixin,
    type NodeData,
    type NodeState,
    type RunningMachine,
    type ResolveNodeData,
    type RunningMachineSet,
    type SourceNodeData,
    type StateUnion,
    type SupergraphStateUnion,
    type TransitionDef,
    type TransitionNames,
} from '@yaw-rx/ystate';
import { currentNode$ } from '../../../utils/machines.js';
import { messageOf } from '../../../utils/messageOf.js';
import { streamHas } from '../../../utils/streams.js';
import { type HealthCheckTimings, resolveHealthCheckTimings, retryDelayMs } from '../healthCheckTimings.js';
import {
    ReadThroughConnectionsGraph,
    type readThroughConnectionsOf,
    type ReadThroughConnectionsState,
} from './readThroughConnections.js';
import { isNode, nodeDataOnEntry$, type RunningNode } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions } from '@yaw-rx/ystate/operators';

/** How long a failed read waits before reading again. */
export type ReadRetryBackoff = Pick<HealthCheckTimings, 'retryBackoff'>;

/** What the read machine's states carry beyond the reading graph's own data. */
const READ_FIELDS = ['failedReads', 'waitingOn', 'error'] as const;

/** Both chains, the ones a read needs unless it says otherwise. */
const BOTH_CHAINS: RpcConnection[] = ['ethereum', 'solana'];

/**
 * A state's data without what the read machine adds to it: the reading
 * graph's own data.
 *
 * @param data A state's data.
 * @returns The data, without `failedReads`, `waitingOn` and `error`.
 */
function ownDataOf<TData extends object>(data: unknown): TData {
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
export const dueOn = (trigger$: Observable<unknown>): Observable<unknown> => trigger$.pipe(startWith(undefined));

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
 * One read through the connections: how it came back (`read`), and the node
 * that made it, with the data it read from (`readBy`).
 */
export type ReadThroughConnectionsRead<TData, TPrevious = TData> = {
    read: ConnectedRead<TData>;
    readBy: { node: 'loading' | 'refreshing'; data: TPrevious };
};

/**
 * What a graph built with `readThroughConnectionsOf` reads, and when it
 * reads again: `TData` is what a read returns, `TPrevious` the data it reads
 * from, the shape of the graph's `current` node, `TPush` what each push of
 * `pushedBy` carries.
 */
export interface ReadThroughConnectionsOptions<TData extends NodeData, TPrevious extends NodeData = TData, TPush = never> {
    /** The two chains, with their running connectivity machines. */
    connections: ChainConnections;
    /** The machine's states, from `currentNode$`. */
    state$: Observable<StateUnion<ReadThroughNodes<TPrevious>>>;
    /** The running machine, once started: the subscriber its reads take their turns at the endpoints as. */
    started$: Observable<RunningMachine>;
    /**
     * The read, given the data the state holds (the previous value; the
     * defaults on a first read) and whether it is `loading` or `refreshing`.
     */
    read: (clients: ConnectedReadClients, previous: TPrevious, node: 'loading' | 'refreshing') => Observable<TData>;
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
     * pushes (`gapsOf$`), which are read. A push while the value is read may
     * be newer than what the read brings, so it makes a refresh due once the
     * read lands (default: none; every change is read).
     */
    pushedBy?: {
        pushes: () => Observable<TPush>;
        value: (pushed: TPush, previous: TPrevious) => TData;
    };
    /** Whether Ethereum's calls or logs order applies (default: calls). */
    kind?: 'calls' | 'logs';
    /** The chains the read goes through, or the one transport it needs (default: both chains). */
    needs?: RpcConnection[];
    /**
     * The API method's transport support: which transports its reads may go
     * through, and which first, applied to the configurer's order (default:
     * any transport in the configurer's order). A support the configuration
     * cannot serve is refused when the machine is made.
     */
    transportSupport?: ApiMethodTransportSupport;
    /** How long a failed read waits before reading again. */
    backoff?: ReadRetryBackoff;
    /** Reads again now, while failed. */
    retry$: Subject<void>;
}

/**
 * The transitions of a graph built with `readThroughConnectionsOf`: one
 * shared read per entry into `loading` or `refreshing`, through the chains
 * it needs; waiting for a connection that is lost; reading again after a
 * wait that doubles with each failure in a row; a refresh when `refreshOn`
 * emits; and closing. Spread into the graph's `implement`, next to its own
 * transitions.
 *
 * - The read bringing a value is `valueArrived`.
 * - The needs' connection machines being unable to serve the read, before it
 *   starts or while it runs, is `connectionLost`, and so is a read that
 *   failed for its connections when, checked again, they still cannot.
 * - A read that failed for its connections when, checked again, they can is
 *   `readFailedOnHealthyConnection`: the read itself is the problem.
 * - Any other failure is `readFailed`.
 *
 * @param options What the graph reads, through which chains, and when it reads again.
 * @returns
 *   - `transitions`: the transitions, by name.
 *   - `read$`: the shared read, for a graph's own transitions on it.
 */
export function readThroughConnectionsTransitions<TData extends NodeData, TPrevious extends NodeData = TData, TPush = never>(
    options: ReadThroughConnectionsOptions<TData, TPrevious, TPush>
) {
    const {
        connections,
        state$,
        read,
        refreshOn,
        pushedBy,
        kind = 'calls',
        needs,
        transportSupport = 'any',
        retry$,
    } = options;
    const timings = resolveHealthCheckTimings(options.backoff);
    // Refused here, when the machine is made, if the configuration cannot serve the support.
    checkTransportSupport(connections, kind, needs, transportSupport);

    // `refreshOn`, followed from before each read starts, given the data the
    // read reads from: its first emission says it is following, and any later
    // one that a refresh is due. It is followed through the read and the
    // `current` after it, until the next read, so a change while reading is
    // not missed. The read and `current` hold it, and a move between them in
    // one tick keeps it. A machine started in `current`, with a value it was
    // given, follows it from the start.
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
    // following and the needs can serve it: how it came back, from the read itself.
    const read$: Observable<ReadThroughConnectionsRead<TData, TPrevious>> = merge(
        state$.pipe(filter(isNode('loading'))),
        state$.pipe(filter(isNode('refreshing')))
    ).pipe(
        switchMap(({ node: at, data }) => {
            const previous = ownDataOf<TPrevious>(data);
            return following$().pipe(
                switchMap(() => bothReady$(connections, needs, transportSupport, kind)),
                switchMap(() => options.started$.pipe(take(1))),
                switchMap((machine) =>
                    readThroughConnections$(connections, machine, (clients) => read(clients, previous, at), kind, needs, transportSupport)
                ),
                map((answered): ReadThroughConnectionsRead<TData, TPrevious> => ({
                    read: answered,
                    readBy: { node: at, data: previous },
                }))
            );
        }),
        share()
    );
    // Per entry into `loading` or `refreshing`, the needs that cannot serve the read, from their connection machines'
    // nodes: before it starts; then, while it runs, as one stops being able to, a transport re-checking itself after
    // a failed request counting as able. Nothing once the read has come back.
    const lostBeforeOrWhileReading$: Observable<RpcConnection[]> = state$.pipe(
        filter(({ node }) => node === 'loading' || node === 'refreshing'),
        switchMap(() =>
            merge(
                unusableRpcConnections$(connections, needs, transportSupport, kind).pipe(takeUntil(following$())),
                following$().pipe(
                    switchMap(() => notReady$(connections, true, needs, transportSupport, kind)),
                    filter((waitingOn) => waitingOn.length > 0)
                )
            ).pipe(takeUntil(read$), take(1))
        ),
        share()
    );
    // Each read that failed for its connections: every transport tried could not serve it.
    const failedForConnections$: Observable<ConnectionNotReadyError> = read$.pipe(
        map(({ read: answered }) => answered),
        filter((answered) => answered.outcome === 'failed'),
        map(({ error }) => error),
        filter((error) => error instanceof ConnectionNotReadyError),
        share()
    );
    // A read whose transports could not serve it, none of them because a request got no response: the needs they stand for.
    const notServedBy$: Observable<RpcConnection[]> = failedForConnections$.pipe(
        filter((error) => !error.notReady.some(gotNoResponse)),
        map((error) => [...new Set(error.notReady.map(({ transport }) => needOf(transport, needs ?? BOTH_CHAINS)))])
    );
    // A read some of whose transports got no response, with the needs that cannot serve a read once their probes
    // have checked them again.
    const recheckedAfterNoResponse$: Observable<{ error: ConnectionNotReadyError; waitingOn: RpcConnection[] }> =
        failedForConnections$.pipe(
            filter((error) => error.notReady.some(gotNoResponse)),
            switchMap((error) =>
                notReadyAfterRecheck$(connections, error, needs ?? BOTH_CHAINS, transportSupport, kind).pipe(
                    map((waitingOn) => ({ error, waitingOn }))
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
            $: () =>
                read$.pipe(
                    map(({ read: answered }) => answered),
                    filter(streamHas('outcome', 'succeeded'))
                ),
            next: ({ value }: { value: TData }) => value,
        },
        refreshDue: {
            $: () => refreshDue$,
            next: (_due: unknown, _dest: unknown, source: SourceNodeData<Nodes, 'current'>) => ({ ...ownDataOf<TData>(source), failedReads: 0 }),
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
        // The needs cannot serve the read: before it starts, while it runs, or, once it failed for its connections,
        // still after being checked again.
        connectionLost: {
            $: () =>
                merge(
                    lostBeforeOrWhileReading$,
                    notServedBy$,
                    recheckedAfterNoResponse$.pipe(
                        filter(({ waitingOn }) => waitingOn.length > 0),
                        map(({ waitingOn }) => waitingOn)
                    )
                ),
            next: (waitingOn: RpcConnection[], _dest: unknown, source: SourceNodeData<Nodes, 'loading' | 'refreshing'>) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
                waitingOn,
            }),
        },
        // The read failed for its connections, and, checked again, they can serve it: the read itself failed.
        readFailedOnHealthyConnection: {
            $: () =>
                recheckedAfterNoResponse$.pipe(
                    filter(({ waitingOn }) => waitingOn.length === 0),
                    map(({ error }) => messageOf(error))
                ),
            next: (error: string, _dest: unknown, source: SourceNodeData<Nodes, 'loading' | 'refreshing'>) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads + 1,
                error,
            }),
        },
        // The read failed in any other way.
        readFailed: {
            $: () =>
                read$.pipe(
                    map(({ read: answered }) => answered),
                    filter((answered) => answered.outcome === 'failed'),
                    map(({ error }) => error),
                    filter((error) => !(error instanceof ConnectionNotReadyError)),
                    map((error) => messageOf(error))
                ),
            next: (error: string, _dest: unknown, source: SourceNodeData<Nodes, 'loading' | 'refreshing'>) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads + 1,
                error,
            }),
        },
        connectionsChanged: {
            $: () => waitingOnChanged$(connections, needs, transportSupport, kind),
            next: (
                waitingOn: RpcConnection[],
                _dest: unknown,
                source: SourceNodeData<Nodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
                waitingOn,
            }),
        },
        connectionRestored: {
            $: () => bothReady$(connections, needs, transportSupport, kind),
            next: (
                _restored: unknown,
                _dest: unknown,
                source: SourceNodeData<Nodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
            }),
        },
        retryDue: {
            $: () => retryDue$,
            next: (_due: unknown, _dest: unknown, source: SourceNodeData<Nodes, 'failedWhileLoading' | 'failedWhileRefreshing'>) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
            }),
        },
        retry: {
            $: () => retry$,
            next: (_retry: unknown, _dest: unknown, source: SourceNodeData<Nodes, 'failedWhileLoading' | 'failedWhileRefreshing'>) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
            }),
        },
    };
    return { transitions, read$ };
}

/** The nodes of a graph built with `readThroughConnectionsOf` that have failed. */
const FAILED = new Set<string>([
    'failedWhileLoading',
    'failedWhileRefreshing',
] satisfies ReadThroughConnectionsState['node'][]);

/** The nodes of a graph built with `readThroughConnectionsOf` that wait for a connection or have failed. */
const WAITING_OR_FAILED = new Set<string>([
    ...FAILED,
    ...([
        'waitingForConnectionWhileLoading',
        'waitingForConnectionWhileRefreshing',
    ] satisfies ReadThroughConnectionsState['node'][]),
]);

/**
 * The value a machine built with `readThroughConnectionsOf` holds, for
 * another machine's read: its data once it is `current`, or its error once
 * it fails. While it loads, refreshes or waits for a connection, nothing
 * yet: the reading machine's own wait for its connections takes over.
 *
 * @param machine The running machine read from.
 * @returns Its `current` data, once; errors with its error when it fails.
 */
export function readMachineValue$<TNodes extends ReadThroughNodes<NodeData>, TEdges extends Record<string, EdgeDef<TNodes>>, TTransitions extends Record<string, TransitionDef>, TDeps extends Record<string, AnyIncidenceMachine>>(machine: RunningMachineSet<TNodes, TEdges, TTransitions, TDeps>): Observable<NodeState<TNodes, 'current'>['data']>;
export function readMachineValue$(machine: RunningMachine): Observable<NodeData> {
    return merge(
        machine.state$.pipe(
            filter((state) => state.node === 'current'),
            map((state) => state.data)
        ),
        machine.state$.pipe(
            filter((state) => FAILED.has(state.node)),
            switchMap((state) => throwError(() => new Error(String(state.data.error))))
        )
    ).pipe(take(1));
}

/**
 * Each value a machine built with `readThroughConnectionsOf` holds, as it
 * reads it: its data each time it is `current`. While it loads, refreshes,
 * waits for a connection or fails, nothing: its own state shows why.
 *
 * @param machine The running machine read from.
 * @returns Its `current` data, each time it is `current`.
 */
export function readMachineValues$<TNodes extends ReadThroughNodes<NodeData>, TEdges extends Record<string, EdgeDef<TNodes>>, TTransitions extends Record<string, TransitionDef>, TDeps extends Record<string, AnyIncidenceMachine>>(machine: RunningMachineSet<TNodes, TEdges, TTransitions, TDeps>): Observable<NodeState<TNodes, 'current'>['data']>;
export function readMachineValues$(machine: RunningMachine): Observable<NodeData> {
    return machine.state$.pipe(
        filter((state) => state.node === 'current'),
        map((state) => state.data)
    );
}

/**
 * The states of a machine built with `readThroughConnectionsOf` that
 * another machine reading its value refreshes on: each `current` value
 * `changed` says differs from what it read, each wait for a connection and
 * each failure.
 *
 * @param machine The running machine read from.
 * @param changed Whether a `current` value differs from the one read.
 * @returns Those states.
 */
export function readMachineChanged$<TNodes extends ReadThroughNodes<NodeData>, TEdges extends Record<string, EdgeDef<TNodes>>, TTransitions extends Record<string, TransitionDef>, TDeps extends Record<string, AnyIncidenceMachine>>(
    machine: RunningMachineSet<TNodes, TEdges, TTransitions, TDeps>,
    changed: (data: NodeState<TNodes, 'current'>['data']) => boolean
): Observable<SupergraphStateUnion<TNodes, TEdges, TDeps>>;
export function readMachineChanged$(machine: RunningMachine, changed: (data: NodeData) => boolean): Observable<RunningNode> {
    return machine.state$.pipe(
        filter((state) => (state.node === 'current' ? changed(state.data) : WAITING_OR_FAILED.has(state.node)))
    );
}

/** An edge of `readThroughConnectionsOf`. */
type ReadThroughEdge = keyof typeof ReadThroughConnectionsGraph.edges;

/** One move of a machine built with `readThroughConnectionsOf`: the edge it moved on, the state it left, and the state it entered. */
export type ReadMachineMove<TState extends RunningNode> = { edge: ReadThroughEdge; left: TState; state: TState };

/**
 * Whether a name is an edge of `readThroughConnectionsOf`: the keys
 * `Object.entries` gives are plain strings.
 *
 * @param edge The name.
 * @returns Whether it is an edge of `readThroughConnectionsOf`.
 */
const isReadThroughEdge = (edge: string): edge is ReadThroughEdge => edge in ReadThroughConnectionsGraph.edges;

/**
 * Whether a read machine's move was on `transition`.
 *
 * @param move The move.
 * @param transition A transition of `readThroughConnectionsOf`.
 * @returns Whether the move's edge moves on it.
 */
export const movedOn = (
    move: ReadMachineMove<RunningNode>,
    transition: TransitionNames<typeof ReadThroughConnectionsGraph.edges>
): boolean => ReadThroughConnectionsGraph.edges[move.edge].on === `${transition}.next`;

/**
 * Each move of a machine built with `readThroughConnectionsOf`, for a machine
 * that owns it as its read, as the clock owns its sample: the edge it moved
 * on, the state it left, and the state it entered. ystate emits the edge a
 * machine moves on while `state$` still replays the state it leaves, and
 * then the state it enters, so each edge is paired with both. A read machine
 * can move while it starts (a connection already lost), before anything
 * follows it, so where it is when followed is the first move, on the edge
 * from the state it started in, unless it is still there.
 *
 * @param machine The running read machine.
 * @param started The state it started in: its starting node and data.
 * @returns Its moves.
 */
export function readMachineMoves$<TData extends NodeData>(
    machine: RunningMachineSet<ReadThroughNodes<TData>, ReadThroughShape<TData>['edges']>,
    started: StateUnion<ReadThroughNodes<TData>>
): Observable<ReadMachineMove<StateUnion<ReadThroughNodes<TData>>>> {
    const movedWhileStarting$ = machine.state$.pipe(
        take(1),
        filter((state) => state.node !== started.node),
        map((state) => {
            const [edge] =
                Object.entries(ReadThroughConnectionsGraph.edges).find(([, { from, to }]) => from === started.node && to === state.node) ??
                [];
            if (edge === undefined || !isReadThroughEdge(edge)) throw new Error(`No edge from ${started.node} to ${state.node}.`);
            return { edge, left: started, state };
        })
    );
    const moved$ = machine.event$.pipe(
        map(({ edge }) => edge),
        concatMap((edge) =>
            machine.state$.pipe(
                // The state replayed while the edge is emitted is the one it leaves; the next is the one it enters.
                take(2),
                toArray(),
                map(([left, state]) => ({ edge, left, state }))
            )
        )
    );
    return concat(movedWhileStarting$, moved$);
}

/**
 * The transitions of a graph built with `readThroughConnectionsOf` whose read
 * is a read machine it owns, as the clock owns its sample: each moves as the
 * read machine moves on the transition of the same name. As in
 * `readThroughConnectionsTransitions`, each builds the node's data from the
 * data the graph holds (`source`), with what the read machine's move carries:
 * the connections it waits on, or what it failed with. `valueArrived` is left
 * to the graph, as a value read can end in another of its nodes.
 *
 * @param moves$ The read machine's moves (`readMachineMoves$`).
 * @returns The transitions, by name.
 */
export function readMachineTransitions<TData extends NodeData, TReadData extends NodeData = TData>(
    moves$: Observable<ReadMachineMove<StateUnion<ReadThroughNodes<TReadData>>>>
) {
    type Nodes = ReadThroughNodes<TData>;
    /**
     * The node the read machine entered, on each of its moves on `transition`.
     *
     * @param transition The transition it moved on.
     * @returns The entered node, with its data.
     */
    const entered$ = (transition: TransitionNames<typeof ReadThroughConnectionsGraph.edges>) =>
        moves$.pipe(
            filter((move) => movedOn(move, transition)),
            map(({ state }) => state)
        );
    type ReadNodes = ReadThroughNodes<TReadData>;
    /**
     * The data of the waiting node the read machine entered, on each of its moves on `transition`.
     *
     * @param transition The transition it moved on.
     * @returns The entered waiting node's data.
     */
    const enteredWaiting$ = (transition: TransitionNames<typeof ReadThroughConnectionsGraph.edges>) =>
        merge(
            entered$(transition).pipe(filter(isNode('waitingForConnectionWhileLoading'))),
            entered$(transition).pipe(filter(isNode('waitingForConnectionWhileRefreshing')))
        ).pipe(map(({ data }) => data));
    /**
     * The data of the failed node the read machine entered, on each of its moves on `transition`.
     *
     * @param transition The transition it moved on.
     * @returns The entered failed node's data.
     */
    const enteredFailed$ = (transition: TransitionNames<typeof ReadThroughConnectionsGraph.edges>) =>
        merge(
            entered$(transition).pipe(filter(isNode('failedWhileLoading'))),
            entered$(transition).pipe(filter(isNode('failedWhileRefreshing')))
        ).pipe(map(({ data }) => data));
    return {
        refreshDue: {
            $: () => entered$('refreshDue'),
            next: (_entered: unknown, _dest: unknown, source: SourceNodeData<Nodes, 'current'>) => ({
                ...ownDataOf<TData>(source),
                failedReads: 0,
            }),
        },
        // A push is the new value, as the read machine holds it.
        valuePushed: {
            $: () =>
                entered$('valuePushed').pipe(
                    filter(isNode('current')),
                    map(({ data }) => data)
                ),
            next: (entered: ResolveNodeData<ReadNodes, 'current'>) => ownDataOf<TData>(entered),
        },
        connectionLost: {
            $: () => enteredWaiting$('connectionLost'),
            next: (
                { waitingOn }: ResolveNodeData<ReadNodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>,
                _dest: unknown,
                source: SourceNodeData<Nodes, 'loading' | 'refreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
                waitingOn,
            }),
        },
        connectionsChanged: {
            $: () => enteredWaiting$('connectionsChanged'),
            next: (
                { waitingOn }: ResolveNodeData<ReadNodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>,
                _dest: unknown,
                source: SourceNodeData<Nodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
                waitingOn,
            }),
        },
        connectionRestored: {
            $: () => entered$('connectionRestored'),
            next: (
                _entered: unknown,
                _dest: unknown,
                source: SourceNodeData<Nodes, 'waitingForConnectionWhileLoading' | 'waitingForConnectionWhileRefreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
            }),
        },
        readFailedOnHealthyConnection: {
            $: () => enteredFailed$('readFailedOnHealthyConnection'),
            next: (
                { error }: ResolveNodeData<ReadNodes, 'failedWhileLoading' | 'failedWhileRefreshing'>,
                _dest: unknown,
                source: SourceNodeData<Nodes, 'loading' | 'refreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads + 1,
                error,
            }),
        },
        readFailed: {
            $: () => enteredFailed$('readFailed'),
            next: (
                { error }: ResolveNodeData<ReadNodes, 'failedWhileLoading' | 'failedWhileRefreshing'>,
                _dest: unknown,
                source: SourceNodeData<Nodes, 'loading' | 'refreshing'>
            ) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads + 1,
                error,
            }),
        },
        retryDue: {
            $: () => entered$('retryDue'),
            next: (_entered: unknown, _dest: unknown, source: SourceNodeData<Nodes, 'failedWhileLoading' | 'failedWhileRefreshing'>) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
            }),
        },
        retry: {
            $: () => entered$('retry'),
            next: (_entered: unknown, _dest: unknown, source: SourceNodeData<Nodes, 'failedWhileLoading' | 'failedWhileRefreshing'>) => ({
                ...ownDataOf<TData>(source),
                failedReads: source.failedReads,
            }),
        },
    };
}

/** The nodes and edges of a graph built with `readThroughConnectionsOf`, holding `TData`. */
type ReadThroughShape<TData extends NodeData> = ReturnType<typeof readThroughConnectionsOf<TData>>;

/** The nodes of a graph built with `readThroughConnectionsOf`, holding `TData`. */
type ReadThroughNodes<TData extends NodeData> = ReadThroughShape<TData>['nodes'];

/** What a machine on `readThroughConnectionsOf` reads, through which chains, and when it reads again. */
export type ReadThroughConnectionsMachineOptions<TData extends NodeData, TPush = never> = Omit<
    ReadThroughConnectionsOptions<TData, TData, TPush>,
    'state$' | 'started$' | 'retry$'
> & {
    /** Running machines this one owns, e.g. the chain changes machine its `refreshOn` gates on; its `stop()` stops them too. */
    owns?: RunningMachineSet[];
    /** The node of the graph it starts in, with that node's data (default: `loading`, reading at once). */
    start?: { [TNode in keyof ReadThroughNodes<TData>]: { node: TNode; data: ReadThroughNodes<TData>[TNode] } }[keyof ReadThroughNodes<TData>];
};

/**
 * Starts a machine on a graph built with `readThroughConnectionsOf` alone:
 * implemented with `readThroughConnectionsTransitions`, closed and started
 * in `loading`. A graph with nodes of its own is a machine of its own that
 * owns a machine like this as its read, and moves as it moves
 * (`readMachineMoves$`, `readMachineTransitions`), or gates on it.
 *
 * `TData` is the graph's own data, inferred from the graph: the read, the
 * refresh and the starting data are checked against it at each call.
 *
 * @param graph The graph.
 * @param options What it reads, through which chains, and when it reads again.
 * @returns The running machine, whose `current` carries the value, with
 *   `retry()`, which reads again now, without waiting, while failed, and
 *   `stop()`, which stops it and the machines it owns.
 */
export function startReadThroughConnectionsMachine<TData extends NodeData, TPush = never>(
    graph: IncidenceGraphSetMixin<ReadThroughNodes<TData>, ReadThroughShape<TData>['edges']>,
    options: ReadThroughConnectionsMachineOptions<NoInfer<TData>, TPush>
) {
    const retry$ = new Subject<void>();
    const started$ = new ReplaySubject<RunningMachineSet<ReadThroughNodes<TData>, ReadThroughShape<TData>['edges']>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    // A support the configuration cannot serve is refused here; the machines this one owns were made for it, and stop.
    const { transitions } = (() => {
        try {
            return readThroughConnectionsTransitions<TData, TData, TPush>({
                ...options,
                state$: currentNode$(started$),
                started$: running$,
                retry$,
            });
        } catch (refused) {
            for (const owned of options.owns ?? []) owned.stop();
            throw refused;
        }
    })();
    const { node, data } = options.start ?? { node: 'loading', data: undefined };

    const machine = graph
        .implement(transitions)
        .close()
        .start(node, undefined, data === undefined ? undefined : { [node]: data });
    started$.next(machine);
    running$.next(machine);

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = machine;
    return Object.assign(machine, {
        retry: () => retry$.next(),
        stop: () => {
            stop();
            for (const owned of options.owns ?? []) owned.stop();
        },
    });
}

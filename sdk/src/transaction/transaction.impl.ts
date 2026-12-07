import {
    type EdgeDef,
    type IncidenceGraphSetMixin,
    type NodeData,
    type RunningMachine,
    type StateUnion,
    type TransitionDef,
    type TransitionNames,
    type Widen,
} from '@yaw-rx/ystate';
import {
    distinctUntilChanged,
    EMPTY,
    filter,
    map,
    Observable,
    of,
    ReplaySubject,
    shareReplay,
    Subject,
    switchMap,
    takeUntil,
    withLatestFrom,
} from 'rxjs';
import { type RpcConnection } from '../proofRequest/connectedRead.js';
import { type GraphState, type StartedMachine, stateOf$ } from '../utils/machines.js';

/** Thrown in a send request's gate when what sends the transaction is not usable. */
export class NotReadyToSendError extends Error {
    constructor(readonly waitingOn: RpcConnection[]) {
        super(`Not ready to send: waiting on ${waitingOn.join(', ')}.`);
        this.name = 'NotReadyToSendError';
    }
}

/** A running machine that follows a sent transaction on its chain: its states, and `close()`. */
export interface TransactionFollower<TState extends GraphState = GraphState> {
    state$: Observable<TState>;
    close(): void;
}

/** The machine following a sent transaction while the transaction machine is `pending`, with what `pending` holds. */
export interface Following<TPending, TFollower> {
    follower: TFollower;
    pending: TPending;
}

/**
 * What a transaction machine is started with: the chain's own parts, and
 * the graph's own transitions. `TFollower` is the chain's machine that
 * follows a sent transaction.
 */
export interface TransactionMachineStart<
    TNodes extends Record<string, NodeData> & { ready: NodeData; pending: NodeData },
    TEdges extends Record<string, EdgeDef<TNodes>>,
    TFollower extends TransactionFollower,
> {
    /** Its starting data in `ready`: what it is made for. */
    ready: TNodes['ready'];
    /** Whether what sends it (a wallet, or the chain's connection) is usable, as it changes. */
    usable$: Observable<boolean>;
    /** What a send request waits on while it is not usable. */
    waitingOn: RpcConnection[];
    /** The chain's machine that follows the sent transaction, made on entering `pending` with what it holds. */
    follow: (pending: TNodes['pending']) => TFollower;
    /**
     * Each ending of the graph, by its name: the ending's data once the
     * follower's state shows the transaction ended that way, given that
     * state and what `pending` holds; `undefined` otherwise.
     */
    endings: Record<string, (state: ObservedState<TFollower>, pending: TNodes['pending']) => object | undefined>;
    /**
     * The graph's own transitions: its sending node's, given the machine's
     * states, typed by the graph, and the running machine, the subscriber
     * the requests they make take their turns as.
     */
    ownTransitions: (
        state$: Observable<StateUnion<TNodes>>,
        started$: Observable<RunningMachine>
    ) => Partial<Record<TransitionNames<TEdges>, TransitionDef>>;
}

/** The states a follower's `state$` gives. */
type ObservedState<TFollower extends TransactionFollower> = TFollower extends TransactionFollower<infer TState> ? TState : never;

/**
 * Starts a transaction machine on a graph built with `transactionOf`, in
 * `ready` with what it is made for. Every chain's transaction is this
 * machine; the chain gives only what follows its sent transaction and how
 * that machine's state shows each ending.
 *
 * - A send request is gated on `usable$`: usable, the graph's sending node
 *   takes it; not usable, it moves to `notReadyToSend` with `waitingOn`.
 * - On entering `pending`, `follow` makes the machine that follows the sent
 *   transaction; it is closed on leaving `pending`, and when this machine
 *   stops. Each ending is entered once its function finds it in that
 *   machine's state.
 *
 * @param graph The graph.
 * @param start What it is made for, what sends it, what follows it, its endings and its own transitions.
 * @returns The running machine. Its controls and members:
 *   - `send()`: sends it, from `ready`, `refused`, `sendFailed` or an ending that accepts a send again.
 *   - `dismiss()`: leaves `notReadyToSend` for `ready` without sending.
 *   - `following$`: the machine following the sent transaction while it is `pending`, `undefined` otherwise; its own
 *     state shows how the transaction is read, its waits for the connection and its failures.
 *   - `close()`: stops the machine.
 */
export function startTransactionMachine<
    TNodes extends Record<string, NodeData> & { ready: NodeData; pending: NodeData },
    TEdges extends Record<string, EdgeDef<TNodes>>,
    TFollower extends TransactionFollower,
>(graph: IncidenceGraphSetMixin<TNodes, TEdges>, start: TransactionMachineStart<TNodes, TEdges, TFollower>) {
    const { ready, usable$, waitingOn, follow, endings } = start;
    const send$ = new Subject<void>();
    const dismiss$ = new Subject<void>();
    const started$ = new ReplaySubject<StartedMachine<GraphState>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    const state$ = stateOf$(started$);
    const stopped$ = running$.pipe(
        switchMap(({ status$ }) => status$),
        filter((status) => status !== 'running')
    );

    // The machine following the sent transaction while this one is `pending`: one per entry, closed on leaving
    // `pending` or when this machine stops.
    const following$ = state$.pipe(
        map((state) => (state.node === 'pending' ? (state.data as TNodes['pending']) : undefined)),
        distinctUntilChanged(),
        switchMap((pending) =>
            pending === undefined
                ? of(undefined)
                : new Observable<Following<TNodes['pending'], TFollower>>((subscriber) => {
                      const follower = follow(pending);
                      subscriber.next({ follower, pending });
                      return () => follower.close();
                  })
        ),
        takeUntil(stopped$),
        shareReplay({ bufferSize: 1, refCount: true })
    );

    // What the transaction is made for: the fields `ready` holds, kept through the gate.
    const madeForOf = (data: object) =>
        Object.fromEntries(Object.keys(ready).map((field) => [field, (data as Record<string, unknown>)[field]]));
    const keep = (_event: unknown, _dest: unknown, source: object) => madeForOf(source);
    const gate = {
        // A request while what sends it is not usable errors into `notReadyToSend`.
        send: {
            $: () =>
                send$.pipe(
                    withLatestFrom(usable$),
                    map(([, usable]) => {
                        if (!usable) throw new NotReadyToSendError(waitingOn);
                    })
                ),
            next: keep,
            error: (_notReady: unknown, _dest: unknown, source: object) => ({ ...madeForOf(source), waitingOn }),
        },
        readyToSend: { $: () => usable$.pipe(filter(Boolean)), next: keep },
        dismiss: { $: () => dismiss$, next: keep },
    };
    // Each ending, entered once the follower's state shows it.
    const ended = Object.fromEntries(
        Object.entries(endings).map(([ending, endingOf]) => [
            ending,
            {
                $: () =>
                    following$.pipe(
                        switchMap((following) =>
                            following === undefined
                                ? EMPTY
                                : following.follower.state$.pipe(
                                      map((state) => endingOf(state as ObservedState<TFollower>, following.pending)),
                                      filter((data): data is object => data !== undefined)
                                  )
                        )
                    ),
                next: (data: object) => data,
            },
        ])
    );

    // It starts `ready`, with what it is made for.
    const entry = 'ready' as Extract<keyof TNodes, string>;
    // The shared transitions and the graph's own, composed here; ystate checks each against the graph's edges.
    const machine = graph
        .implement({
            ...gate,
            ...ended,
            // The machine's states are the graph's.
            ...start.ownTransitions(state$ as Observable<StateUnion<TNodes>>, running$),
        } as Parameters<typeof graph.implement>[0])
        .close()
        .start(entry, undefined, { [entry]: ready } as { [K in typeof entry]?: Widen<TNodes[K]> });
    // Its states are the graph's (`StateUnion<TNodes>`), whose node names are strings.
    started$.next(machine as StartedMachine<GraphState>);
    running$.next(machine as RunningMachine);

    return Object.assign(machine, {
        send: () => send$.next(),
        dismiss: () => dismiss$.next(),
        following$,
        close: () => machine.stop(),
    });
}

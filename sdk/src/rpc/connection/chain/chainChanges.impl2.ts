import {
    catchError,
    combineLatest,
    concat,
    connectable,
    defer,
    distinctUntilChanged,
    EMPTY,
    exhaustMap,
    filter,
    map,
    merge,
    mergeMap,
    NEVER,
    type Observable,
    of,
    ReplaySubject,
    retry,
    scan,
    share,
    skipWhile,
    startWith,
    Subject,
    Subscription,
    switchMap,
    take,
    takeUntil,
    throwError,
    timer,
} from 'rxjs';
import { type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import { currentNode$ } from '../../../utils/machines.js';
import { messageOf } from '../../../utils/messageOf.js';
import { type SubscriptionTransport } from '../apiMethodTransportSupport2.js';
import { ChainChangesGraph, type ChainChangesState } from './chainChanges2.js';
import { type SeatedSubscriptionEvent, type SubscriptionEvent, SubscriptionRefusedError } from '../transport/websocket/seatPool2.js';
import { isEdge, nodeDataOnEntry$, nodeOnEntry$ } from '@yaw-rx/ystate/selectors';

/**
 * Where a poll got to: the latest position, whether the ones it covered changed the chain, and what it read of
 * them. `TPolled` is what one poll reads.
 */
export type Poll<TPolled = never> = {
    lastPolled: number;
    changed: boolean;
    /** What the poll read, as it came back; left out by a poll that reads nothing. */
    polled?: readonly TPolled[];
};

/**
 * How one chain's changes machine subscribes and polls: what is the chain's
 * own. `TTransport` is the transports it subscribes on, `TPush` what each
 * push of its subscription carries, and `TPolled` what each of its polls reads.
 */
export interface ChainChangesOptions<TTransport extends SubscriptionTransport, TPush, TPolled = never> {
    /** The transports its API method's subscriptions go through that are usable, in that order, as it changes. */
    subscribable$: Observable<TTransport[]>;
    /** The transports it may subscribe through, each of which `seatedOn` gives the subscription on. */
    transports: readonly TTransport[];
    /**
     * The subscription on each transport it may subscribe through, through
     * that transport's pool: whether it has a seat, the node accepting it each
     * time it is made, then each push; given the running machine, once
     * started, on whose behalf it asks. A transport left out is never asked.
     */
    seatedOn: (started$: Observable<RunningMachine>) => Partial<Record<TTransport, Observable<SeatedSubscriptionEvent<TPush>>>>;
    /**
     * One poll, its requests on the machine's turns: the latest position,
     * whether the chain changed, and what it read; `undefined` when no
     * position newer than `lastPolled` arrived. The first poll, with no
     * `lastPolled`, only reads the latest one.
     */
    poll$: (lastPolled: number | undefined, tenantMachine: RunningMachine) => Observable<Poll<TPolled> | undefined>;
    /** Whether the chain can serve a poll, as it changes. */
    callsUsable$: Observable<boolean>;
    /** How often it polls while no transport can subscribe. */
    pollIntervalMs: number;
}

/**
 * Whether the machine follows the chain in a state: subscribed and
 * acknowledged, or polled at least once.
 *
 * @param data A state's data.
 * @returns `true` once it has.
 */
const followed = (data: ChainChangesState['data']): boolean =>
    'acknowledged' in data ? data.acknowledged : data.lastPolled !== undefined;

/** One transport's subscription for the machine, held for its whole life; `TPush` is what each push carries. */
interface HeldSubscription<TPush> {
    /** Whether the transport's pool gives it a seat, as that changes; `false` for good once the node refused it. */
    hasSeat$: Observable<boolean>;
    /**
     * Whether the node has accepted it on the session serving now, as that
     * changes: from its acknowledgement until the seat or the session goes,
     * or a subscribe goes unanswered.
     */
    acceptedNow$: Observable<boolean>;
    /**
     * The node accepting it on the session serving now, if it has (replayed
     * to a subscriber when `replayAccepted`), then each time it accepts it
     * again on a new session and each push; errors when the node refuses it.
     */
    events$: (replayAccepted: boolean) => Observable<SubscriptionEvent<TPush>>;
}

/**
 * A running chain changes machine, with `stop()`. `TPush` is what each of its pushes carries; `TPolled` is what each
 * of its polls reads.
 */
export interface ChainChanges<TPush, TPolled>
    extends RunningMachineSet<typeof ChainChangesGraph.nodes, typeof ChainChangesGraph.edges> {
    /** Each push the machine counts as a change, with what it carries, while subscribed: the push is the delta. */
    pushed$: Observable<TPush>;
    /** What each poll read, while polling: the poll's one call is the data. */
    polled$: Observable<TPolled>;
}

/**
 * Starts a chain changes machine over one chain's subscriptions and polls:
 * subscribed on the first transport its API method's subscriptions go
 * through that is usable, has a seat in its pool and whose subscription the
 * node has accepted on the session serving now, else polling. A subscribe
 * that goes unanswered moves it to the next such transport, or to polling,
 * until the node accepts it again. The machine asks each transport's pool for a
 * seat from its start until it closes, so a seat freeing up while it polls
 * moves it back to subscribing, and a seat given to another subscription
 * moves it to polling.
 *
 * @param options How the chain subscribes and polls.
 * @returns The running machine; `changes` counts the changes. It hands out:
 *   - `pushed$`: what each push carries, while subscribed.
 *   - `polled$`: what each poll found at the position the clock reports, while polling. Nothing is compared with
 *     what was delivered before, so it is no record of every change: a stretch it did not observe is a gap, for
 *     whoever holds the records to find.
 *   Its control:
 *   - `stop()`: stops the machine and its seat requests.
 */
export function startChainChangesMachine<TTransport extends SubscriptionTransport, TPush, TPolled = never>({
    subscribable$: usable$,
    transports,
    seatedOn,
    poll$,
    callsUsable$,
    pollIntervalMs,
}: ChainChangesOptions<TTransport, TPush, TPolled>): ChainChanges<TPush, TPolled> {
    const stoppedRunning$ = new Subject<void>();
    const started$ = new ReplaySubject<RunningMachineSet<typeof ChainChangesGraph.nodes, typeof ChainChangesGraph.edges>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    const state$ = currentNode$(started$);
    const seated = seatedOn(running$);
    const holding = new Subscription();

    /**
     * One transport's subscription, asked for from now until the machine closes.
     *
     * @param transport The transport.
     * @returns Whether it has a seat, and its events.
     */
    const held = (transport: TTransport): HeldSubscription<TPush> => {
        const asked = connectable((seated[transport] ?? EMPTY).pipe(takeUntil(stoppedRunning$)), {
            connector: () => new Subject<SeatedSubscriptionEvent<TPush>>(),
            resetOnDisconnect: false,
        });
        const hasSeat$ = connectable(
            asked.pipe(
                filter((event) => event.kind === 'hasSeat' || event.kind === 'noSeat'),
                map((event) => event.kind === 'hasSeat'),
                startWith(false),
                catchError(() => of(false)),
                distinctUntilChanged()
            ),
            { connector: () => new ReplaySubject<boolean>(1), resetOnDisconnect: false }
        );
        // Whether the node has accepted it on the session serving now: reset whenever the seat changes, the
        // transport stops being usable, as the session it was accepted on has gone, or a subscribe went unanswered.
        const acceptedNow$ = connectable(
            merge(
                asked,
                usable$.pipe(
                    filter((usable) => !usable.includes(transport)),
                    map(() => 'unusable' as const)
                )
            ).pipe(
                scan(
                    (accepted: boolean, event) =>
                        event === 'unusable' || event.kind === 'hasSeat' || event.kind === 'noSeat' || event.kind === 'unacknowledged'
                            ? false
                            : event.kind === 'acknowledged' || accepted,
                    false
                ),
                startWith(false),
                catchError(() => of(false)),
                distinctUntilChanged()
            ),
            { connector: () => new ReplaySubject<boolean>(1), resetOnDisconnect: false }
        );
        holding.add(acceptedNow$.connect());
        holding.add(hasSeat$.connect());
        holding.add(asked.connect());
        const pushes$ = asked.pipe(
            filter((event) => event.kind === 'acknowledged' || event.kind === 'received'),
            map(
                (event): SubscriptionEvent<TPush> =>
                    event.kind === 'acknowledged' ? { kind: 'acknowledged' } : { kind: 'notification', result: event.event }
            )
        );
        return {
            hasSeat$,
            acceptedNow$,
            events$: (replayAccepted) =>
                defer(() =>
                    concat(
                        replayAccepted
                            ? acceptedNow$.pipe(
                                  take(1),
                                  filter((accepted) => accepted),
                                  map((): SubscriptionEvent<TPush> => ({ kind: 'acknowledged' }))
                              )
                            : EMPTY,
                        pushes$
                    )
                ),
        };
    };
    // Each transport's subscription, in the order of `transports`.
    const heldSubscriptions = transports.map((transport) => held(transport));
    /**
     * The subscription held on one of the transports. A state's data holds the transport's name as a string: one
     * `subscribable$` gave.
     *
     * @param transport The transport.
     * @returns Its subscription.
     */
    const subscriptionOn = (transport: string): HeldSubscription<TPush> =>
        heldSubscriptions[transports.findIndex((each) => each === transport)];

    // The transports it can subscribe on: usable, in order, with a seat in their pool, and the subscription accepted by
    // the node on the session serving now. A subscribe that goes unanswered takes its transport out, so the machine
    // moves to the next one or polls until the node accepts it again.
    const subscribable$: Observable<TTransport[]> = combineLatest([
        usable$,
        ...transports.map((transport) =>
            combineLatest([subscriptionOn(transport).hasSeat$, subscriptionOn(transport).acceptedNow$]).pipe(
                map(([hasSeat, accepted]) => hasSeat && accepted)
            )
        ),
    ]).pipe(
        map(([usable, ...subscribedNow]) =>
            usable.filter((transport) => subscribedNow[transports.indexOf(transport)] === true)
        ),
        distinctUntilChanged((a, b) => a.length === b.length && a.every((transport, i) => b[i] === transport))
    );

    /**
     * The transport to subscribe on: the first usable one not in
     * `unsupported`, as it changes; `undefined` while there is none. The
     * transport a subscription was lost on (`lostOn`) is left out until it
     * has been unusable once.
     */
    const noUsable: TTransport[] = [];
    const chosen$ = (unsupported: string[], lostOn?: string) =>
        subscribable$.pipe(
            scan(
                ({ waiting }, usable) => ({
                    waiting: waiting && lostOn !== undefined && usable.some((transport) => transport === lostOn),
                    usable,
                }),
                { waiting: true, usable: noUsable }
            ),
            map(({ waiting, usable }) =>
                usable.find((transport) => !unsupported.includes(transport) && !(waiting && transport === lostOn))
            ),
            distinctUntilChanged()
        );

    const entered$ = nodeOnEntry$(state$);

    // Each poll while polling, shared: the `polls` transition counts it, and `polled$` hands out what it read.
    const polls$ = nodeDataOnEntry$(state$, 'polling').pipe(
        switchMap(({ lastPolled }) =>
            // It polls only while the chain can serve a poll, and waits in `polling` otherwise.
            callsUsable$.pipe(
                switchMap((usable) =>
                    !usable
                        ? NEVER
                        : // The first poll goes out at once: it is where the machine starts following from.
                          (lastPolled === undefined
                              ? timer(pollIntervalMs, pollIntervalMs).pipe(startWith(0))
                              : timer(pollIntervalMs, pollIntervalMs)
                          ).pipe(
                              exhaustMap(() =>
                                  running$.pipe(
                                      take(1),
                                      switchMap((tenantMachine) => poll$(lastPolled, tenantMachine))
                                  )
                              ),
                              filter((poll) => poll !== undefined)
                          )
                )
            )
        ),
        share()
    );

    const machine = ChainChangesGraph.implement({
        pushes: {
            $: () =>
                nodeDataOnEntry$(state$, 'subscribed').pipe(
                    switchMap(({ transport }) =>
                        subscriptionOn(transport).events$(false).pipe(
                            filter((event) => event.kind === 'notification'),
                            // The count is the machine's; what a push carries is `pushed$`'s.
                            map((): void => undefined),
                            // Only a refusal is an error; a subscription ending any other way is lost.
                            catchError((error: unknown) =>
                                error instanceof SubscriptionRefusedError ? throwError(() => error) : EMPTY
                            )
                        )
                    )
                ),
            next: (_push, _dest, source) => ({ ...source, changes: source.changes + 1 }),
            error: (_refused, _dest, source) => ({
                changes: source.changes + 1,
                unsupported: [...source.unsupported, source.transport],
                lastPolled: undefined,
                lostOn: undefined,
            }),
            complete: (_lost, _dest, source) => ({
                changes: source.changes + 1,
                unsupported: source.unsupported,
                lastPolled: undefined,
                lostOn: source.transport,
            }),
        },
        acceptances: {
            $: () =>
                nodeDataOnEntry$(state$, 'subscribed').pipe(
                    // The node having accepted it before the machine subscribed is replayed, once. Its refusal or its
                    // loss is the pushes' to act on, so this stream never ends.
                    switchMap(({ transport, acknowledged }) =>
                        merge(
                            subscriptionOn(transport).events$(!acknowledged).pipe(
                                filter((event) => event.kind === 'acknowledged'),
                                map((): void => undefined),
                                catchError(() => EMPTY)
                            ),
                            NEVER
                        )
                    )
                ),
            // Accepted again on a new session, a change may have fallen between the two sessions.
            next: (_accepted, _dest, source) => ({
                ...source,
                acknowledged: true,
                changes: source.changes + (source.acknowledged ? 1 : 0),
            }),
        },
        subscribable: {
            $: () =>
                entered$.pipe(
                    switchMap((state) =>
                        chosen$(state.data.unsupported, 'lostOn' in state.data ? state.data.lostOn : undefined).pipe(
                            filter((transport) => transport !== undefined),
                            filter((transport) => state.node !== 'subscribed' || transport !== state.data.transport)
                        )
                    )
                ),
            next: (transport, _dest, source) => ({
                changes: source.changes + (followed(source) ? 1 : 0),
                unsupported: source.unsupported,
                transport,
                acknowledged: false,
            }),
        },
        unsubscribable: {
            $: () =>
                nodeDataOnEntry$(state$, 'subscribed').pipe(
                    switchMap(({ unsupported }) => chosen$(unsupported)),
                    filter((transport) => transport === undefined)
                ),
            next: (_none, _dest, source) => ({
                changes: source.changes + 1,
                unsupported: source.unsupported,
                lastPolled: undefined,
                lostOn: undefined,
            }),
        },
        polls: {
            // Where the poll got to and whether it found a change; what it read goes out on `polled$`, never through
            // the machine's own state.
            $: () => polls$.pipe(map(({ lastPolled, changed }) => ({ lastPolled, changed }))),
            next: ({ lastPolled, changed }, _dest, source) => ({
                ...source,
                lastPolled,
                changes: source.changes + (changed ? 1 : 0),
            }),
            error: (failure: unknown, _dest, source) => ({ ...source, error: messageOf(failure) }),
        },
        pollDue: {
            $: () => timer(pollIntervalMs),
            next: (_due, _dest, source) => ({
                changes: source.changes,
                unsupported: source.unsupported,
                lastPolled: source.lastPolled,
                lostOn: source.lostOn,
            }),
        },
    });

    const running = machine.close().start('polling');
    started$.next(running);
    running$.next(running);
    // The seat requests end with the machine, however it ends.
    holding.add(
        running.status$
            .pipe(
                filter((status) => status !== 'running'),
                take(1)
            )
            .subscribe(() => stoppedRunning$.next())
    );

    // Each push the machine counts (`pushed`), with what it carries: the notifications on the transport it is
    // subscribed on, while it is.
    const pushed$ = state$.pipe(
        map((state) => (state.node === 'subscribed' ? state.data.transport : undefined)),
        distinctUntilChanged(),
        switchMap((transport) =>
            transport === undefined ? EMPTY : subscriptionOn(transport).events$(false).pipe(catchError(() => EMPTY))
        ),
        filter((event) => event.kind === 'notification'),
        map(({ result }) => result)
    );

    // What each poll read, while polling. A failed poll ends nothing here: the polls are followed again on the next
    // entry into `polling`.
    const polled$: Observable<TPolled> = polls$.pipe(
        mergeMap((poll) => poll.polled ?? []),
        retry()
    );

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = running;
    return Object.assign(running, {
        pushed$,
        polled$,
        stop: () => {
            stop();
            holding.unsubscribe();
        },
    });
}

/**
 * A running chain changes machine's changes, for a reading machine's
 * `refreshOn` to gate on: the count of changes once the machine follows the
 * chain (subscribed and acknowledged, or its first poll has read the latest
 * position), then at each change. It starts nothing: the machine is started
 * and stopped by its owner.
 *
 * @param changes The running chain changes machine.
 * @returns The count of changes: first where it follows from, then at each change.
 */
export const changesOf$ = (changes: RunningMachineSet<typeof ChainChangesGraph.nodes, typeof ChainChangesGraph.edges>): Observable<number> =>
    changes.state$.pipe(
        skipWhile(({ data }) => !followed(data)),
        map(({ data }) => data.changes),
        distinctUntilChanged()
    );

/**
 * A running chain changes machine's gaps, for the `refreshOn` of a reading
 * machine whose value its pushes carry (`pushedBy`): its changes as
 * `changesOf$` counts them, but for the pushes (`pushed`), which bring the
 * value themselves. A gap is a change no push carried: the node accepting
 * the subscription again on a new session, a move between subscribing and
 * polling, or a poll that found one. ystate emits a transition's edge before
 * the state it enters, so each push is counted before its change shows.
 *
 * @param changes The running chain changes machine.
 * @returns The count of gaps: first where it follows from, then at each gap.
 */
export const gap$ = (changes: RunningMachineSet<typeof ChainChangesGraph.nodes, typeof ChainChangesGraph.edges>): Observable<number> =>
    merge(
        changes.event$.pipe(
            filter(isEdge('pushed')),
            map(() => 'pushed' as const)
        ),
        changes.state$
    ).pipe(
        scan(
            ({ pushes, state }: { pushes: number; state?: ChainChangesState }, next: 'pushed' | ChainChangesState) =>
                next === 'pushed' ? { pushes: pushes + 1, state } : { pushes, state: next },
            { pushes: 0 }
        ),
        filter((counted) => counted.state !== undefined),
        filter((counted) => followed(counted.state.data)),
        map(({ pushes, state }) => state.data.changes - pushes),
        distinctUntilChanged()
    );

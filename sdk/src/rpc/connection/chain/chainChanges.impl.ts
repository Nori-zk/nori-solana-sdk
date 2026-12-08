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
    NEVER,
    type Observable,
    of,
    ReplaySubject,
    scan,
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
import { type RunningMachine } from '@yaw-rx/ystate';
import { currentNode$, type StartedMachine } from '../../../utils/machines.js';
import { messageOf } from '../../../utils/messageOf.js';
import { MAX_BLOCK_RANGE_PER_QUERY } from '../../eth/blockRanges.js';
import { blockNumber$ } from '../../eth/blockNumber.js';
import { ethRpcRead$ } from '../../eth/ethRpcRead.js';
import { type EthereumLog, type EthereumNewHead, type EthereumPushOf } from '../../eth/pushes.js';
import { type SolanaPush } from '../../solana/solanaChanges.impl.js';
import { type EthereumLogsFilter } from '../../eth/topics.js';
import { type ApiMethodTransportSupport, providedTransportsFor, type SubscriptionTransport } from '../apiMethodTransportSupport.js';
import { ChainChangesGraph, type ChainChangesState } from './chainChanges.js';
import { type SeatedSubscriptionEvent, type SubscriptionEvent, SubscriptionRefusedError } from '../transport/websocket/seatPool.js';
import {
    type Ethereum,
    ethereumCallsUsable$,
    forCalls$,
    forLogs$,
    subscriptionsOf,
} from '../connections.js';
import { nodeDataOnEntry$, nodeOnEntry$ } from '@yaw-rx/ystate/selectors';

/** A state of the chain changes machine but `closed`. */
type FollowingState = Exclude<ChainChangesState, { node: 'closed' }>;

/** Where a poll got to: the latest block or slot, and whether the ones it covered changed the chain. */
export type Poll = {
    lastPolled: number;
    changed: boolean;
};

/**
 * How one chain's changes machine subscribes and polls: what is the chain's
 * own. `TTransport` is the transports it subscribes on, and `TPush` what each
 * push of its subscription carries.
 */
export interface ChainChangesOptions<TTransport extends SubscriptionTransport, TPush> {
    /** The transports its API method's subscriptions go through that are usable, in that order, as it changes. */
    subscribable$: Observable<TTransport[]>;
    /**
     * The subscription on each transport it may subscribe through, through
     * that transport's pool: whether it has a seat, the node accepting it each
     * time it is made, then each push; given the running machine, once
     * started, on whose behalf it asks. A transport left out is never asked.
     */
    seatedOn: (started$: Observable<RunningMachine>) => Partial<Record<TTransport, Observable<SeatedSubscriptionEvent<TPush>>>>;
    /**
     * One poll from `lastPolled`, its requests on the machine's turns: the
     * latest block or slot, and whether the chain changed since; `undefined`
     * when none arrived. The first poll, with no `lastPolled`, only reads the
     * latest one.
     */
    poll$: (lastPolled: number | undefined, machine: RunningMachine) => Observable<Poll | undefined>;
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
const followed = (data: FollowingState['data']): boolean =>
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
 * @returns The running machine; `changes` counts the changes. Its control:
 *   - `close()`: moves the machine to `closed`.
 */
export function startChainChangesMachine<TTransport extends SubscriptionTransport, TPush>({
    subscribable$: usable$,
    seatedOn,
    poll$,
    callsUsable$,
    pollIntervalMs,
}: ChainChangesOptions<TTransport, TPush>) {
    const close$ = new Subject<void>();
    const started$ = new ReplaySubject<StartedMachine<ChainChangesState>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    const state$ = currentNode$(started$);
    const seated = seatedOn(running$);
    const transports = Object.keys(seated) as TTransport[];
    const holding = new Subscription();

    /**
     * One transport's subscription, asked for from now until the machine closes.
     *
     * @param transport The transport.
     * @returns Whether it has a seat, and its events.
     */
    const held = (transport: TTransport): HeldSubscription<TPush> => {
        const asked = connectable((seated[transport] ?? EMPTY).pipe(takeUntil(close$)), {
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
            filter(
                (event): event is Extract<SeatedSubscriptionEvent<TPush>, { kind: 'acknowledged' | 'received' }> =>
                    event.kind === 'acknowledged' || event.kind === 'received'
            ),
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
     * The subscription held on one of the transports.
     *
     * @param transport The transport.
     * @returns Its subscription.
     */
    const subscriptionOn = (transport: TTransport): HeldSubscription<TPush> => heldSubscriptions[transports.indexOf(transport)];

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
            (usable as TTransport[]).filter((transport) => subscribedNow[transports.indexOf(transport)] === true)
        ),
        distinctUntilChanged((a, b) => a.length === b.length && a.every((transport, i) => b[i] === transport))
    );

    /**
     * The transport to subscribe on: the first usable one not in
     * `unsupported`, as it changes; `undefined` while there is none. The
     * transport a subscription was lost on (`lostOn`) is left out until it
     * has been unusable once.
     */
    const chosen$ = (unsupported: string[], lostOn?: string) =>
        subscribable$.pipe(
            scan(
                ({ waiting }, usable) => ({
                    waiting: waiting && lostOn !== undefined && usable.some((transport) => transport === lostOn),
                    usable,
                }),
                { waiting: true, usable: [] as SubscriptionTransport[] }
            ),
            map(({ waiting, usable }) =>
                usable.find((transport) => !unsupported.includes(transport) && !(waiting && transport === lostOn))
            ),
            distinctUntilChanged()
        );

    const entered$ = nodeOnEntry$(state$).pipe(
        filter((state): state is FollowingState => state.node !== 'closed')
    );

    const machine = ChainChangesGraph.implement({
        pushes: {
            $: () =>
                nodeDataOnEntry$(state$, 'subscribed').pipe(
                    // A state's data holds the transport's name as a string: one `subscribable$` gave.
                    switchMap(({ transport }) =>
                        subscriptionOn(transport as TTransport).events$(false).pipe(
                            filter((event) => event.kind === 'notification'),
                            // The count is the machine's; what a push carries is `pushes$`'s.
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
                            subscriptionOn(transport as TTransport).events$(!acknowledged).pipe(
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
                            filter(
                                (transport): transport is SubscriptionTransport =>
                                    transport !== undefined &&
                                    (state.node !== 'subscribed' || transport !== state.data.transport)
                            )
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
            $: () =>
                nodeDataOnEntry$(state$, 'polling').pipe(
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
                                                  switchMap((machine) => poll$(lastPolled, machine))
                                              )
                                          ),
                                          filter((poll): poll is Poll => poll !== undefined)
                                      )
                            )
                        )
                    )
                ),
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
        close: {
            $: () => close$,
            next: () => ({}),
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
            .subscribe(() => close$.next())
    );

    // Each push the machine counts (`pushed`), with what it carries: the notifications on the transport it is
    // subscribed on, while it is.
    const pushes$ = state$.pipe(
        map((state) => (state.node === 'subscribed' ? (state.data.transport as TTransport) : undefined)),
        distinctUntilChanged(),
        switchMap((transport) =>
            transport === undefined ? EMPTY : subscriptionOn(transport).events$(false).pipe(catchError(() => EMPTY))
        ),
        filter((event): event is Extract<SubscriptionEvent<TPush>, { kind: 'notification' }> => event.kind === 'notification'),
        map(({ result }) => result)
    );

    return Object.assign(running, {
        /** Each push the machine counts as a change, with what it carries; for a reading machine's `pushedBy`. */
        pushes$,
        close: () => {
            close$.next();
            holding.unsubscribe();
        },
    });
}

/**
 * Starts following whether Ethereum changes: subscribed on the first
 * transport its API method's subscriptions go through (the configurer's
 * subscriptions order with the method's transport support applied) that is
 * usable and has a seat in its pool, else polling through the reads the
 * support allows.
 *
 * Its pushes are what the subscription pushes: each new head
 * (`EthereumNewHead`), or with a logs filter each log (`EthereumLog`).
 *
 * @param chain The Ethereum chain.
 * @param logsFilter The logs that count as a change; every new block when omitted.
 * @param transportSupport The API method's transport support (default: any transport in the configurer's order).
 * @returns The running machine; `changes` counts the changes. Its control:
 *   - `close()`: moves the machine to `closed`.
 * @throws As `providedSubscriptionTransports` and `providedSupportedTransportsInConfigurersOrder`, when the
 *   configuration cannot serve the support.
 */
export function createChainChangesMachine<TFilter extends EthereumLogsFilter | undefined = undefined>(
    chain: Ethereum,
    logsFilter?: TFilter,
    transportSupport: ApiMethodTransportSupport = 'any'
): ChainChanges<EthereumPushOf<TFilter>> {
    // Refused here, on construction, when the configuration cannot serve the support.
    const { transports, subscribable$, seatedSubscription$, pollIntervalMs } = subscriptionsOf(chain, transportSupport);
    providedTransportsFor(transportSupport, chain.configuredTransports, 'calls');
    if (logsFilter !== undefined) providedTransportsFor(transportSupport, chain.configuredTransports, 'logs');
    const params = logsFilter === undefined ? ['newHeads'] : ['logs', logsFilter];
    /**
     * The subscription through one transport's pool, on the machine's behalf.
     *
     * @param started$ The running machine, once started.
     * @param transport The transport.
     */
    const seated = (started$: Observable<RunningMachine>, transport: SubscriptionTransport) =>
        started$.pipe(
            take(1),
            switchMap((machine) => seatedSubscription$<EthereumPushOf<TFilter>>(transport, params, machine))
        );
    return startChainChangesMachine({
        subscribable$,
        // Only the transports its support lets it subscribe through are asked for a seat.
        seatedOn: (started$): Partial<Record<SubscriptionTransport, Observable<SeatedSubscriptionEvent<EthereumPushOf<TFilter>>>>> => ({
            ...(transports.includes('websocket') && { websocket: seated(started$, 'websocket') }),
            ...(transports.includes('wallet') && { wallet: seated(started$, 'wallet') }),
        }),
        // A gap longer than one log query counts as one change.
        poll$: (lastBlock, machine) =>
            forCalls$(chain, machine, (provider) => blockNumber$(provider, 'latest'), transportSupport).pipe(
                switchMap((latest) => {
                    if (lastBlock === undefined) return of({ lastPolled: latest, changed: false });
                    if (latest <= lastBlock) return of(undefined);
                    if (logsFilter === undefined || latest - lastBlock > MAX_BLOCK_RANGE_PER_QUERY)
                        return of({ lastPolled: latest, changed: true });
                    return forLogs$(
                        chain,
                        machine,
                        (provider) =>
                            ethRpcRead$(
                                () => provider.getLogs({ ...logsFilter, fromBlock: lastBlock + 1, toBlock: latest }),
                                `Log query over blocks ${lastBlock + 1}-${latest} failed.`
                            ),
                        transportSupport
                    ).pipe(map((logs) => ({ lastPolled: latest, changed: logs.length > 0 })));
                })
            ),
        callsUsable$: ethereumCallsUsable$(chain, false, transportSupport),
        pollIntervalMs,
    });
}

/** What a chain changes machine's subscription pushes: Ethereum's new heads or logs, or what a Solana watch pushes. */
export type ChainPush = EthereumNewHead | EthereumLog | SolanaPush;

/**
 * A running chain changes machine, with `close()`: Ethereum's, or Solana's
 * (`createSolanaChangesMachine`). `TPush` is what each of its pushes carries;
 * any of them by default.
 */
export type ChainChanges<TPush = ChainPush> = ReturnType<typeof startChainChangesMachine<SubscriptionTransport, TPush>>;

/**
 * A running chain changes machine's changes, for a reading machine's
 * `refreshOn` to gate on: the count of changes once the machine follows the
 * chain (subscribed and acknowledged, or its first poll has read the latest
 * block), then at each change. It starts nothing: the machine is started
 * and closed by its owner.
 *
 * @param changes The running chain changes machine.
 * @returns The count of changes: first where it follows from, then at each change.
 */
export const changesOf$ = (changes: ChainChanges): Observable<number> =>
    changes.state$.pipe(
        filter((state): state is FollowingState => state.node !== 'closed'),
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
export const gapsOf$ = (changes: ChainChanges): Observable<number> =>
    merge(
        changes.event$.pipe(
            filter(({ edge }) => edge === 'pushed'),
            map(() => 'pushed' as const)
        ),
        changes.state$
    ).pipe(
        scan(
            ({ pushes, state }: { pushes: number; state?: ChainChangesState }, next: 'pushed' | ChainChangesState) =>
                next === 'pushed' ? { pushes: pushes + 1, state } : { pushes, state: next },
            { pushes: 0 }
        ),
        filter(
            (counted): counted is { pushes: number; state: FollowingState } =>
                counted.state !== undefined && counted.state.node !== 'closed' && followed(counted.state.data)
        ),
        map(({ pushes, state }) => state.data.changes - pushes),
        distinctUntilChanged()
    );

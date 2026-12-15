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
import { type Block } from 'ethers';
import { positionReached$ } from '../../../chains/chainClock.impl.js';
import { currentNode$ } from '../../../utils/machines.js';
import { messageOf } from '../../../utils/messageOf.js';
import { ethRpcRead$ } from '../../eth/ethRpcRead.js';
import { type EthereumLog, type EthereumNewHead } from '../../eth/pushes.js';
import { type SolanaPush } from '../../solana/solanaChanges.impl.js';
import { type EthereumLogsFilter } from '../../eth/topics.js';
import { type ApiMethodTransportSupport, providedTransportsFor, type SubscriptionTransport } from '../apiMethodTransportSupport.js';
import { ChainChangesGraph, type ChainChangesState } from './chainChanges.js';
import { type SeatedSubscriptionEvent, type SubscriptionEvent, SubscriptionRefusedError } from '../transport/websocket/seatPool.js';
import {
    type ChainConnections,
    ethereumCallsUsable$,
    forCalls$,
    forLogs$,
    subscriptionsOf,
} from '../connections.js';
import { isEdge, nodeDataOnEntry$, nodeOnEntry$ } from '@yaw-rx/ystate/selectors';

/**
 * Where a poll got to: the latest block or slot, whether the ones it covered changed the chain, and what it read of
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
    /**
     * The subscription on each transport it may subscribe through, through
     * that transport's pool: whether it has a seat, the node accepting it each
     * time it is made, then each push; given the running machine, once
     * started, on whose behalf it asks. A transport left out is never asked.
     */
    seatedOn: (started$: Observable<RunningMachine>) => Partial<Record<TTransport, Observable<SeatedSubscriptionEvent<TPush>>>>;
    /**
     * One poll, its requests on the machine's turns: the latest block or slot,
     * whether the chain changed, and what it read; `undefined` when no block or
     * slot newer than `lastPolled` arrived. The first poll, with no
     * `lastPolled`, only reads the latest one.
     */
    poll$: (lastPolled: number | undefined, machine: RunningMachine) => Observable<Poll<TPolled> | undefined>;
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
 *   - `pushes$`: what each push carries, while subscribed.
 *   - `latest$`: the latest it observed, as it came: each push while subscribed, and while polling what each poll
 *     found at the block or slot the clock reports. Nothing is compared with what was delivered before, so it is no
 *     record of every change: a stretch it did not observe is a gap, for whoever holds the records to find.
 *   Its control:
 *   - `stop()`: stops the machine and its seat requests.
 */
export function startChainChangesMachine<TTransport extends SubscriptionTransport, TPush, TPolled = never>({
    subscribable$: usable$,
    seatedOn,
    poll$,
    callsUsable$,
    pollIntervalMs,
}: ChainChangesOptions<TTransport, TPush, TPolled>) {
    const stoppedRunning$ = new Subject<void>();
    const started$ = new ReplaySubject<RunningMachineSet<typeof ChainChangesGraph.nodes, typeof ChainChangesGraph.edges>>(1);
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
    const noUsable: SubscriptionTransport[] = [];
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

    // Each poll while polling, shared: the `polls` transition counts it, and `latest$` hands out what it read.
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
                                      switchMap((machine) => poll$(lastPolled, machine))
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
            // Where the poll got to and whether it found a change; what it read goes out on `latest$`, never through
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
    const pushes$ = state$.pipe(
        map((state) => (state.node === 'subscribed' ? (state.data.transport as TTransport) : undefined)),
        distinctUntilChanged(),
        switchMap((transport) =>
            transport === undefined ? EMPTY : subscriptionOn(transport).events$(false).pipe(catchError(() => EMPTY))
        ),
        filter((event) => event.kind === 'notification'),
        map(({ result }) => result)
    );

    // The latest it observed, as it came: each push while subscribed, and what each poll found while polling. A
    // failed poll ends nothing here: the polls are followed again on the next entry into `polling`.
    const latest$: Observable<TPush | TPolled> = merge(
        pushes$,
        polls$.pipe(
            mergeMap((poll) => poll.polled ?? []),
            retry()
        )
    );

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = running;
    return Object.assign(running, {
        // CHECKME AI TRASH: `pushes$` is a subset of `latest$` (the same pushes, without what polls find). A consumer
        // that takes `pushes$` gets nothing while polling, which brings back the dependence on the mode `latest$` removes.
        /** Each push the machine counts as a change, with what it carries; for a reading machine's `pushedBy`. */
        pushes$,
        /** The latest it observed, as it came: each push while subscribed, and what each poll found while polling. */
        latest$,
        stop: () => {
            stop();
            holding.unsubscribe();
        },
    });
}

/**
 * A number as a JSON-RPC quantity, the form a subscription pushes it in: hex, `0x` first, no leading zeros.
 *
 * @param value The number.
 * @returns The quantity.
 */
const hexQuantity = (value: number): string => `0x${value.toString(16)}`;

/**
 * Starts following whether Ethereum changes: subscribed on the first
 * transport its API method's subscriptions go through (the configurer's
 * subscriptions order with the method's transport support applied) that is
 * usable and has a seat in its pool, else polling through the reads the
 * support allows.
 *
 * Subscribed, it makes no call: each push is handed out on `latest$` as it
 * came, each new head (`EthereumNewHead`), or with a logs filter each log
 * (`EthereumLog`).
 *
 * Polling, each poll takes the block the Ethereum clock says the chain is at,
 * with no request. When that block is newer than the last one polled, it
 * makes one call, which is the data, and hands out what came back on
 * `latest$`: with a logs filter the matching logs in that block, read from
 * the clock and not from the last block read; with none, the latest block
 * (`Block`). While the connection is down nothing is polled, so the blocks
 * that pass meanwhile are left as a gap, as they are while a subscription is
 * down.
 *
 * @param chain The Ethereum chain.
 * @param logsFilter The logs that count as a change; every new block when omitted.
 * @param transportSupport The API method's transport support (default: any transport in the configurer's order).
 * @returns The running machine; `changes` counts the changes. Its control:
 *   - `stop()`: stops the machine and its seat requests.
 * @throws As `providedSubscriptionTransports` and `providedSupportedTransportsInConfigurersOrder`, when the
 *   configuration cannot serve the support.
 */
// Every new block: called without a logs filter. With `strictNullChecks` off, an `undefined` filter would also match
// the overload below, so this one comes first.
export function createChainChangesMachine(
    chain: ChainConnections['ethereum'],
    logsFilter?: undefined,
    transportSupport?: ApiMethodTransportSupport
): ChainChanges<EthereumNewHead, Block>;
export function createChainChangesMachine(
    chain: ChainConnections['ethereum'],
    logsFilter: EthereumLogsFilter,
    transportSupport?: ApiMethodTransportSupport
): ChainChanges<EthereumLog, EthereumLog>;
export function createChainChangesMachine(
    chain: ChainConnections['ethereum'],
    logsFilter?: EthereumLogsFilter,
    transportSupport: ApiMethodTransportSupport = 'any'
): ChainChanges<EthereumNewHead | EthereumLog, Block | EthereumLog> {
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
            switchMap((machine) => seatedSubscription$<EthereumNewHead | EthereumLog>(transport, params, machine))
        );
    /**
     * The one call a poll makes, which is the data: the matching logs in `block`, or the latest block.
     *
     * @param machine The running machine, on whose turns the call goes.
     * @param block The block the clock says the chain is at.
     * @returns What the call returned, once.
     */
    const polled$ = (machine: RunningMachine, block: number): Observable<readonly (Block | EthereumLog)[]> =>
        logsFilter === undefined
            ? forCalls$(
                  chain,
                  machine,
                  (provider) => ethRpcRead$(() => provider.getBlock('latest'), 'Failed to read the latest block.'),
                  transportSupport
              ).pipe(map((latest) => (latest === null ? [] : [latest])))
            : forLogs$(
                  chain,
                  machine,
                  (provider) =>
                      ethRpcRead$(
                          () => provider.getLogs({ ...logsFilter, fromBlock: block, toBlock: block }),
                          `Log query over block ${block} failed.`
                      ),
                  transportSupport
              ).pipe(
                  map((logs) =>
                      // Each log in the shape a subscription pushes it.
                      logs.map(
                          (log): EthereumLog => ({
                              address: log.address,
                              topics: log.topics,
                              data: log.data,
                              blockNumber: hexQuantity(log.blockNumber),
                              blockHash: log.blockHash,
                              transactionHash: log.transactionHash,
                              transactionIndex: hexQuantity(log.transactionIndex),
                              logIndex: hexQuantity(log.index),
                              removed: log.removed,
                          })
                      )
                  )
              );
    return startChainChangesMachine({
        subscribable$,
        // Only the transports its support lets it subscribe through are asked for a seat.
        seatedOn: (started$): Partial<Record<SubscriptionTransport, Observable<SeatedSubscriptionEvent<EthereumNewHead | EthereumLog>>>> => ({
            ...(transports.includes('websocket') && { websocket: seated(started$, 'websocket') }),
            ...(transports.includes('wallet') && { wallet: seated(started$, 'wallet') }),
        }),
        // The block comes from the clock, with no request, so a poll's one call is the data itself.
        poll$: (lastBlock, machine): Observable<Poll<Block | EthereumLog> | undefined> =>
            chain.clock$.pipe(
                take(1),
                switchMap((clock) => positionReached$(clock)),
                switchMap((block) => {
                    if (lastBlock !== undefined && block <= lastBlock) return of(undefined);
                    return polled$(machine, block).pipe(
                        map((polled) => ({ lastPolled: block, changed: polled.length > 0, polled }))
                    );
                })
            ),
        callsUsable$: ethereumCallsUsable$(chain, false, transportSupport),
        pollIntervalMs,
    });
}

/** What a chain changes machine's subscription pushes: Ethereum's new heads or logs, or what a Solana watch pushes. */
export type ChainPush = EthereumNewHead | EthereumLog | SolanaPush;

/**
 * A running chain changes machine, with `stop()`: Ethereum's, or Solana's
 * (`createSolanaChangesMachine`). `TPush` is what each of its pushes carries,
 * any of them by default; `TPolled` is what each of its polls reads, nothing by
 * default.
 */
export type ChainChanges<TPush = ChainPush, TPolled = never> = ReturnType<
    typeof startChainChangesMachine<SubscriptionTransport, TPush, TPolled>
>;

/**
 * A running chain changes machine's changes, for a reading machine's
 * `refreshOn` to gate on: the count of changes once the machine follows the
 * chain (subscribed and acknowledged, or its first poll has read the latest
 * block), then at each change. It starts nothing: the machine is started
 * and stopped by its owner.
 *
 * @param changes The running chain changes machine.
 * @returns The count of changes: first where it follows from, then at each change.
 */
export const changesOf$ = (changes: ChainChanges): Observable<number> =>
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
export const gapsOf$ = (changes: ChainChanges): Observable<number> =>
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

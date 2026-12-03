import { type RunningMachine } from '@yaw-rx/ystate';
import {
    bufferTime,
    catchError,
    combineLatest,
    concat,
    type Connectable,
    connectable,
    defer,
    distinctUntilChanged,
    endWith,
    filter,
    finalize,
    from,
    map,
    merge,
    mergeMap,
    NEVER,
    type Observable,
    of,
    pairwise,
    ReplaySubject,
    scan,
    share,
    shareReplay,
    startWith,
    Subject,
    switchMap,
    take,
    takeUntil,
    tap,
    throwError,
    timer,
    withLatestFrom,
} from 'rxjs';
import { type TransportFailure } from './connectionCheck.js';
import { type ConnectionProbeMachine } from './connectionProbe.impl.js';
import { type ReconnectingWebSocketSubject } from './websocket.js';

/**
 * How much a subscription needs the socket: `wssOnly` must be pushed,
 * `preferWss` is pushed when the socket has room and polled when it has not,
 * `either` takes whatever room is left.
 */
export type SubscriptionMode = 'wssOnly' | 'preferWss' | 'either';

/** The order seats are given in: every `wssOnly` subscription first, then `preferWss`, then `either`. */
const SEATING_ORDER: readonly SubscriptionMode[] = ['wssOnly', 'preferWss', 'either'];

/**
 * How long the socket has to go without a cut before it counts as not cut
 * recently. Endpoints let a socket run 28 to 60 s before cutting it again
 * (WEBSOCKET-LIMITS.md), so the window is longer than that.
 */
const QUIET_WINDOW_MS = 90_000;

/** What one subscription brings on one socket: the endpoint accepting it there, then each push. */
export type SubscriptionEvent<TPush> = { kind: 'acknowledged' } | { kind: 'notification'; result: TPush };

/** What the asker of a seat sees: whether it has a seat, as that changes, and while it has one, each push for its subscription. */
export type SeatedSubscriptionEvent<TEvent> =
    | { kind: 'hasSeat' }
    | { kind: 'noSeat' }
    | { kind: 'received'; event: TEvent };

/**
 * How a client's subscriptions ask the pool for a seat, on the asking
 * machine's behalf. The subscription is made on the socket only while it
 * has a seat, and the pool makes it again on each socket that comes to serve.
 */
export type PooledSubscribe<TSubscription> = <TPush>(
    subscription: TSubscription,
    mode: SubscriptionMode
) => Observable<SeatedSubscriptionEvent<TPush>>;

/** Which constraint the endpoint cut us for: how many subscriptions we had on the socket, or how much they pushed. */
export type ConstraintExceeded = 'subscriptionCount' | 'pushes';

/** What is measured on one socket's seat pool each second. */
export interface WebSocketSeatPoolMetrics {
    /** The subscriptions asking for a seat. */
    seatRequests: number;
    /** The subscriptions with a seat. */
    subscriptionsWithASeat: number;
    /** The subscriptions open on the socket: each one the endpoint accepted on it. */
    socketSubscriptions: number;
    /** The most subscriptions we put on the socket; `Infinity` before a cut sets one. */
    assumedMaxSubscriptionCount: number;
    /** The pushes this second, from every subscription on the socket together. */
    pushesPerSecond: number;
}

/** The `wssOnly` subscriptions the endpoint will not carry: the app will not work as it should. */
export interface SeatWarning {
    /** The endpoint. */
    url: string;
    /** Which constraint the endpoint cut us for. */
    constraintExceeded: ConstraintExceeded;
    /** The machines whose `wssOnly` subscriptions the endpoint will not carry. */
    machines: readonly RunningMachine[];
}

/** One subscription asking for a seat: what to subscribe to, its mode, the machine that asked, and its pushes per second. */
interface SeatRequest {
    subscription: unknown;
    mode: SubscriptionMode;
    machine: RunningMachine;
    pushesPerSecond$: Observable<number>;
}

/**
 * What happened to a subscription with a seat: the endpoint accepted it on
 * the socket, a push arrived for it, the endpoint refused it, or it came off
 * the socket.
 */
type SubscriptionActivity =
    | { request: SeatRequest; acknowledged: true }
    | { request: SeatRequest; received: unknown }
    | { request: SeatRequest; failed: unknown }
    | { request: SeatRequest; ended: true };

/** Each cut, what it tells us, and each subscription with a seat with its pushes per second when the endpoint cut us. */
type Cut = { pushRates: readonly PushRate[] } & (
    | { constraintExceeded: 'subscriptionCount'; assumedMaxSubscriptionCount: number }
    | {
          constraintExceeded: 'pushes';
          /** The subscription cut: the busiest `either`, or the busiest `preferWss` when no `either` is on the socket. */
          busiestSubscriptionCut: SeatRequest | undefined;
          /** The `wssOnly` subscriptions the endpoint will not carry. They are never cut. */
          wssOnlyNotCarried: readonly SeatRequest[];
      }
);

/** A subscription on the socket and its pushes per second. */
type PushRate = { request: SeatRequest; rate: number };

/**
 * The busiest subscription among those given: the one with the most pushes per second, in one mode, or in any.
 *
 * @param rates The subscriptions and their pushes per second.
 * @param mode The mode to look in; every mode when left out.
 * @returns The busiest, or `undefined` when none is in that mode.
 */
const busiestOf = (rates: readonly PushRate[], mode?: SubscriptionMode): SeatRequest | undefined =>
    rates
        .filter(({ request }) => mode === undefined || request.mode === mode)
        .reduce<PushRate | undefined>((busiest, next) => (busiest === undefined || next.rate > busiest.rate ? next : busiest), undefined)
        ?.request;

/**
 * The subscriptions with a seat:
 *
 * - A `wssOnly` subscription that has a seat keeps it, even when the assumed
 *   max subscription count goes down.
 * - The seats left under the count go to the other `wssOnly` ones first, in
 *   the order asked, then `preferWss`, then `either`, leaving out the busiest
 *   subscriptions moved to http. A `wssOnly` that asks when the seats are
 *   full gets none.
 * - `preferWss` and `either` are each ordered from the lightest to the
 *   heaviest by their pushes per second at the cuts. So when the count goes
 *   down, the heaviest `either` loses its seat first, then the heaviest
 *   `preferWss`.
 * - A subscription that has not been on the socket at a cut has no pushes
 *   recorded. It goes after the others in its mode, so it never takes the
 *   seat of one already seated. Equal ones keep the order asked.
 *
 * @param seatRequests The subscriptions asking for a seat, in the order asked.
 * @param assumedMaxSubscriptionCount The most subscriptions we put on the socket.
 * @param busiestSubscriptionsMovedToHttp The busiest subscriptions taken off the socket because it was cut for pushes.
 * @param pushesPerSecondAtCuts Each subscription's pushes per second at the last cut it was on the socket for.
 * @param withASeat The subscriptions with a seat now.
 * @returns The subscriptions with a seat next.
 */
const seatingOf = (
    seatRequests: readonly SeatRequest[],
    assumedMaxSubscriptionCount: number,
    busiestSubscriptionsMovedToHttp: readonly SeatRequest[],
    pushesPerSecondAtCuts: ReadonlyMap<SeatRequest, number>,
    withASeat: ReadonlySet<SeatRequest>
): ReadonlySet<SeatRequest> => {
    const wssOnlyKeepingTheirSeats = seatRequests.filter((request) => request.mode === 'wssOnly' && withASeat.has(request));
    const inSeatingOrder = SEATING_ORDER.flatMap((mode) => {
        const inMode = seatRequests.filter(
            (request) =>
                request.mode === mode && !wssOnlyKeepingTheirSeats.includes(request) && !busiestSubscriptionsMovedToHttp.includes(request)
        );
        return mode === 'wssOnly'
            ? inMode
            : inMode.sort((a, b) => (pushesPerSecondAtCuts.get(a) ?? Infinity) - (pushesPerSecondAtCuts.get(b) ?? Infinity));
    });
    const seatsLeft = Math.max(0, assumedMaxSubscriptionCount - wssOnlyKeepingTheirSeats.length);
    return new Set([...wssOnlyKeepingTheirSeats, ...inSeatingOrder.slice(0, seatsLeft)]);
};

/** Whether two sets hold the same members. */
const sameMembers = <TMember>(a: ReadonlySet<TMember>, b: ReadonlySet<TMember>): boolean =>
    a.size === b.size && [...a].every((member) => b.has(member));

/** Whether two lists hold the same members in the same order. */
const sameList = <TMember>(a: readonly TMember[], b: readonly TMember[]): boolean =>
    a.length === b.length && a.every((member, i) => b[i] === member);

/**
 * The seat pool of one URL a websocket connects to: the only way a
 * subscription gets onto the socket. An endpoint limits how many
 * subscriptions a socket can have and how much they push, and cuts the
 * socket when we go over, so the pool decides which subscriptions go on the
 * socket, and every other one polls over http. It owns each subscription's
 * life on the socket.
 *
 * - Seats go to `wssOnly` subscriptions first, then `preferWss`, then
 *   `either`, up to the assumed max subscription count, leaving out the
 *   busiest subscriptions moved to http.
 * - A subscription lives only on the socket it was made on. So the pool makes
 *   each one with a seat on each socket that comes to serve this URL, through
 *   the vendor's `subscriptionOnSocket$`, ends it when that socket closes,
 *   whoever closed it, and makes it again on the next one. Its seat and its
 *   pushes at the cuts stay with it throughout, and nothing the asker sees
 *   ends because a socket did. A failure that reaches the pool came while
 *   its socket was up: the endpoint refused it, and the asker is told.
 * - It counts from its own runs: a subscription is open on the socket from
 *   the endpoint accepting it there, and every push is counted toward push
 *   volume.
 * - Each cut lowers what we put on the socket:
 *   - The endpoint tells us there are too many subscriptions: the assumed
 *     max subscription count becomes how many were open on the socket.
 *   - The socket closes without a reason: if the network's next check
 *     passes, the internet was up and the endpoint cut us, so the assumed
 *     max subscription count becomes one fewer than were open on the socket.
 *     If the check fails, the internet was down, and nothing changes.
 *   - The endpoint tells us the pushes are too much: the busiest `either`
 *     subscription, the one with the most pushes per second, moves to http,
 *     or the busiest `preferWss` when no `either` is on the socket.
 * - The socket is cut recently from each cut until the quiet window passes
 *   without another.
 * - `wssOnly` subscriptions are never cut. The endpoint will not carry them
 *   when the assumed max subscription count leaves them without a seat, when
 *   one is the busiest subscription on the socket at a pushes cut, or when a
 *   pushes cut finds no `either` or `preferWss` left to cut. Then a warning
 *   names them, on `warnings$` and with `console.warn`.
 * - When the socket connects to another URL, the pool is released, as the
 *   grants are on http: every asker is told why, and asks again for the URL
 *   the socket now connects to.
 *
 * @param socket The reconnecting websocket.
 * @param url The URL this pool is for.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param evidenceOfTooManySubscriptions$ The vendor's evidence that the endpoint told us there are too many subscriptions.
 * @param evidenceOfTooManyPushes$ The vendor's evidence that the endpoint told us the pushes are too much.
 * @param subscriptionOnSocket$ The vendor's one subscription on one socket: made on the socket numbered as given, it
 *   emits `acknowledged` when the endpoint accepts it, then each push; it errors when the endpoint refuses it, and is
 *   unmade on that same socket when it ends.
 * @returns
 *   - `askForSeat$(subscription, mode, machine)`: subscribing asks for a seat, unsubscribing gives it up. Emits
 *     `hasSeat` or `noSeat` as that changes, and while it has a seat, each push for the subscription; errors when the
 *     endpoint refuses it, or when the pool is released.
 *   - `overwhelmed$`: true while the socket was cut recently or a warning stands.
 *   - `warnings$`: each change in the `wssOnly` subscriptions the endpoint will not carry.
 *   - `metrics$`: each second's measurements.
 *   - `release(reason)`: tells every asker the pool is done with, now and later, and why.
 *   - `close()`: stops seating and subscribing.
 */
export function websocketSeatPool<T, TSubscription>(
    socket: ReconnectingWebSocketSubject<T>,
    url: string,
    networkConnectionProbe: Pick<ConnectionProbeMachine, 'event$'>,
    evidenceOfTooManySubscriptions$: Observable<unknown>,
    evidenceOfTooManyPushes$: Observable<unknown>,
    subscriptionOnSocket$: (socketNumber: number, subscription: TSubscription) => Observable<SubscriptionEvent<unknown>>
) {
    /** A stream made hot, replaying its latest value to whoever subscribes later. */
    const replayLatest = <TValue>(source$: Observable<TValue>) =>
        connectable(source$, { connector: () => new ReplaySubject<TValue>(1), resetOnDisconnect: false });

    /** What happens while the socket connects to this pool's URL; nothing from another URL concerns this pool. */
    const atThisUrl = <TValue>(source$: Observable<TValue>): Observable<TValue> =>
        source$.pipe(
            withLatestFrom(socket.url$),
            filter(([, current]) => current === url),
            map(([value]) => value)
        );

    // Each socket's number, each time it comes to serve this URL.
    const servingThisUrl$ = atThisUrl(socket.serving$).pipe(distinctUntilChanged());

    // Why the pool was released, once it is.
    const released = new ReplaySubject<string>(1);

    const requestChanges = new Subject<{ joined: SeatRequest } | { left: SeatRequest }>();
    const seatRequests$ = replayLatest(
        requestChanges.pipe(
            scan(
                (requests: readonly SeatRequest[], change) =>
                    'joined' in change ? [...requests, change.joined] : requests.filter((request) => request !== change.left),
                []
            ),
            startWith<readonly SeatRequest[]>([])
        )
    );

    // The subscriptions open on the socket: each one the endpoint accepted on it, until it is refused or comes off it.
    // Empty again on each socket that comes to serve.
    const socketSubscriptions$ = replayLatest(
        servingThisUrl$.pipe(
            switchMap(() =>
                defer(() => allSubscriptionActivity$).pipe(
                    scan((open: ReadonlySet<SeatRequest>, activity) => {
                        if ('received' in activity) return open;
                        const next = new Set(open);
                        if ('acknowledged' in activity) next.add(activity.request);
                        else next.delete(activity.request);
                        return next;
                    }, new Set<SeatRequest>()),
                    startWith<ReadonlySet<SeatRequest>>(new Set<SeatRequest>())
                )
            ),
            startWith<ReadonlySet<SeatRequest>>(new Set<SeatRequest>())
        )
    );

    // The subscriptions with a seat, each with its pushes per second. One with a seat that has not pushed yet reads 0.
    const pushRatesOfSubscriptionsWithASeat$: Connectable<readonly PushRate[]> = replayLatest(
        defer(() => subscriptionsWithASeat$).pipe(
            switchMap((withASeat) =>
                withASeat.size === 0
                    ? of<readonly PushRate[]>([])
                    : combineLatest(
                          [...withASeat].map((request) => request.pushesPerSecond$.pipe(map((rate): PushRate => ({ request, rate }))))
                      )
            )
        )
    );

    // The subscription on the socket with the most pushes per second, of any mode.
    const busiestSubscription$ = pushRatesOfSubscriptionsWithASeat$.pipe(map((rates) => busiestOf(rates)));

    // The network's next check after now: true if it passed, false if it failed.
    const nextNetworkCheck$ = networkConnectionProbe.event$.pipe(
        filter(({ to }) => to === 'checking'),
        take(1),
        switchMap(() =>
            networkConnectionProbe.event$.pipe(
                filter(({ to }) => to === 'connected' || to === 'disconnected'),
                take(1)
            )
        ),
        map(({ to }) => to === 'connected')
    );

    const closedWithoutAReason$ = atThisUrl(socket.channel.closes$.pipe(filter((close) => close.closed === 'lostWithoutCloseFrame')));

    const cuts$ = connectable(
        merge(
            // Told too many subscriptions: the assumed max subscription count is how many were open on the socket.
            atThisUrl(evidenceOfTooManySubscriptions$).pipe(
                withLatestFrom(socketSubscriptions$, pushRatesOfSubscriptionsWithASeat$),
                map(
                    ([, open, pushRates]): Cut => ({
                        constraintExceeded: 'subscriptionCount',
                        assumedMaxSubscriptionCount: open.size,
                        pushRates,
                    })
                )
            ),
            // Closed without a reason: if the internet was up, one fewer than were open on the socket. The push rates
            // are the ones at the close.
            closedWithoutAReason$.pipe(
                withLatestFrom(socketSubscriptions$, pushRatesOfSubscriptionsWithASeat$),
                switchMap(([, open, pushRates]) =>
                    nextNetworkCheck$.pipe(
                        filter((passed) => passed),
                        map(
                            (): Cut => ({
                                constraintExceeded: 'subscriptionCount',
                                assumedMaxSubscriptionCount: Math.max(0, open.size - 1),
                                pushRates,
                            })
                        )
                    )
                )
            ),
            // Told the pushes are too much: the busiest `either` is cut, or the busiest `preferWss` when no `either` is
            // on the socket. `wssOnly` is never cut: the endpoint will not carry it when it is the busiest on the
            // socket, or when no `either` or `preferWss` was left to cut.
            atThisUrl(evidenceOfTooManyPushes$).pipe(
                withLatestFrom(busiestSubscription$, pushRatesOfSubscriptionsWithASeat$),
                map(([, busiest, rates]): Cut => {
                    const busiestSubscriptionCut = busiestOf(rates, 'either') ?? busiestOf(rates, 'preferWss');
                    const wssOnlyOnTheSocket = rates.map(({ request }) => request).filter((request) => request.mode === 'wssOnly');
                    return {
                        pushRates: rates,
                        constraintExceeded: 'pushes',
                        busiestSubscriptionCut,
                        wssOnlyNotCarried:
                            busiest?.mode === 'wssOnly' ? [busiest] : busiestSubscriptionCut === undefined ? wssOnlyOnTheSocket : [],
                    };
                })
            )
        ),
        { connector: () => new Subject<Cut>(), resetOnDisconnect: false }
    );

    const assumedMaxSubscriptionCount$ = replayLatest(
        cuts$.pipe(
            filter((cut) => cut.constraintExceeded === 'subscriptionCount'),
            map((cut) => cut.assumedMaxSubscriptionCount),
            startWith(Infinity)
        )
    );

    const busiestSubscriptionsMovedToHttp$ = replayLatest(
        cuts$.pipe(
            filter((cut) => cut.constraintExceeded === 'pushes'),
            map((cut) => cut.busiestSubscriptionCut),
            filter((busiestSubscriptionCut): busiestSubscriptionCut is SeatRequest => busiestSubscriptionCut !== undefined),
            scan((moved: readonly SeatRequest[], busiestSubscriptionCut) => [...moved, busiestSubscriptionCut], []),
            startWith<readonly SeatRequest[]>([])
        )
    );

    // Each subscription's pushes per second at the last cut it was on the socket for. Seating sorts by these, so the
    // order changes only at a cut, never because a subscription stopped pushing when it lost its seat.
    const pushesPerSecondAtCuts$ = replayLatest(
        merge(cuts$, requestChanges.pipe(filter((change): change is { left: SeatRequest } => 'left' in change))).pipe(
            scan((atCuts: ReadonlyMap<SeatRequest, number>, event) => {
                const next = new Map(atCuts);
                if ('left' in event) next.delete(event.left);
                else event.pushRates.forEach(({ request, rate }) => next.set(request, rate));
                return next;
            }, new Map<SeatRequest, number>()),
            startWith<ReadonlyMap<SeatRequest, number>>(new Map<SeatRequest, number>())
        )
    );

    // The `wssOnly` subscriptions that exceed the pushes constraint, from the last pushes cut. If the busiest subscription
    // on the socket was `wssOnly`, it is that one. If there was no `either` or `preferWss` left to cut, it is every
    // `wssOnly` one.
    const wssOnlyNotCarriedForPushes$ = replayLatest(
        cuts$.pipe(
            filter((cut): cut is Extract<Cut, { constraintExceeded: 'pushes' }> => cut.constraintExceeded === 'pushes'),
            map((cut) => cut.wssOnlyNotCarried),
            startWith<readonly SeatRequest[]>([])
        )
    );

    // True from each cut until the quiet window passes without another.
    const cutRecently$ = replayLatest(
        cuts$.pipe(
            switchMap(() => concat(of(true), timer(QUIET_WINDOW_MS).pipe(map(() => false)))),
            startWith(false),
            distinctUntilChanged()
        )
    );

    const subscriptionsWithASeat$ = replayLatest(
        combineLatest([seatRequests$, assumedMaxSubscriptionCount$, busiestSubscriptionsMovedToHttp$, pushesPerSecondAtCuts$]).pipe(
            scan(
                (withASeat: ReadonlySet<SeatRequest>, [requests, count, moved, atCuts]) =>
                    seatingOf(requests, count, moved, atCuts, withASeat),
                new Set<SeatRequest>()
            ),
            distinctUntilChanged(sameMembers)
        )
    );

    /**
     * One subscription's activity, from when it gets a seat until it loses it.
     * A subscription lives only on the socket it was made on, so it is made on
     * each socket that comes to serve this URL and ended when that socket
     * closes, whoever closed it. Ending it as its socket closes comes before
     * anything the closing socket fails it with, so a failure that does reach
     * here came while its socket was up: the endpoint refused it.
     *
     * @param request The subscription.
     * @returns The endpoint accepting it on each socket, each push for it, or how the endpoint refused it, then that it
     *   came off the socket.
     */
    const subscriptionActivity$ = (request: SeatRequest): Observable<SubscriptionActivity> =>
        servingThisUrl$.pipe(
            switchMap((socketNumber) =>
                subscriptionOnSocket$(socketNumber, request.subscription as TSubscription).pipe(
                    map(
                        (event): SubscriptionActivity =>
                            event.kind === 'acknowledged' ? { request, acknowledged: true } : { request, received: event.result }
                    ),
                    takeUntil(socket.channel.closes$)
                )
            ),
            catchError((failed: unknown) => of<SubscriptionActivity>({ request, failed })),
            takeUntil(subscriptionsWithASeat$.pipe(filter((withASeat) => !withASeat.has(request)))),
            endWith<SubscriptionActivity>({ request, ended: true })
        );

    // Every subscription's activity, each from when it gets a seat until it loses it.
    const allSubscriptionActivity$: Connectable<SubscriptionActivity> = connectable(
        subscriptionsWithASeat$.pipe(
            startWith(new Set<SeatRequest>()),
            pairwise(),
            mergeMap(([before, after]) => from([...after].filter((request) => !before.has(request)))),
            mergeMap(subscriptionActivity$)
        ),
        { connector: () => new Subject<SubscriptionActivity>(), resetOnDisconnect: false }
    );

    const askForSeat$ = <TPush>(
        subscription: TSubscription,
        mode: SubscriptionMode,
        machine: RunningMachine
    ): Observable<SeatedSubscriptionEvent<TPush>> =>
        defer(() => {
            const request: SeatRequest = {
                subscription,
                mode,
                machine,
                // Counted from when it asks until it gives up its seat request.
                pushesPerSecond$: defer(() =>
                    allSubscriptionActivity$.pipe(
                        filter((activity) => activity.request === request && 'received' in activity),
                        bufferTime(1000),
                        map((pushes) => pushes.length),
                        startWith(0),
                        takeUntil(requestChanges.pipe(filter((change) => 'left' in change && change.left === request)))
                    )
                ).pipe(shareReplay({ bufferSize: 1, refCount: false })),
            };
            const received$ = allSubscriptionActivity$.pipe(
                filter((activity) => activity.request === request && ('received' in activity || 'failed' in activity)),
                mergeMap(
                    (activity): Observable<SeatedSubscriptionEvent<TPush>> =>
                        'received' in activity
                            ? of({ kind: 'received', event: activity.received as TPush })
                            : throwError(() => (activity as { failed: unknown }).failed)
                )
            );
            // Subscribing to askForSeat$ adds this request to the seat requests; unsubscribing removes it.
            const asking$ = defer(() => {
                requestChanges.next({ joined: request });
                return NEVER;
            }).pipe(finalize(() => requestChanges.next({ left: request })));
            const seat$ = subscriptionsWithASeat$.pipe(
                map((withASeat) => withASeat.has(request)),
                distinctUntilChanged(),
                map((hasSeat): SeatedSubscriptionEvent<TPush> => ({ kind: hasSeat ? 'hasSeat' : 'noSeat' }))
            );
            // Once the pool is released, the asker is told why, and asks again for the URL the socket now connects to.
            const release$ = released.pipe(switchMap((reason) => throwError(() => new Error(reason))));
            return merge(received$, asking$, seat$, release$);
        });

    // The `wssOnly` subscriptions the assumed max subscription count leaves without a seat.
    const wssOnlyWithoutASeat$ = combineLatest([seatRequests$, subscriptionsWithASeat$]).pipe(
        map(([requests, withASeat]) => requests.filter((request) => request.mode === 'wssOnly' && !withASeat.has(request))),
        distinctUntilChanged(sameList)
    );

    // The `wssOnly` subscriptions a pushes cut found the endpoint will not carry, among those still asking for a seat.
    const wssOnlyOverThePushLimit$ = combineLatest([seatRequests$, wssOnlyNotCarriedForPushes$]).pipe(
        map(([requests, notCarried]) => notCarried.filter((request) => requests.includes(request))),
        distinctUntilChanged(sameList)
    );

    /**
     * The warnings for one constraint: each change in the `wssOnly` subscriptions it leaves uncarried, while there are any,
     * each also printed with `console.warn`.
     *
     * @param notCarried$ The `wssOnly` subscriptions the constraint leaves uncarried.
     * @param constraintExceeded The constraint.
     * @returns The warnings.
     */
    const warningsFor$ = (notCarried$: Observable<readonly SeatRequest[]>, constraintExceeded: ConstraintExceeded): Observable<SeatWarning> =>
        notCarried$.pipe(
            filter((notCarried) => notCarried.length > 0),
            map((notCarried) => ({ url, constraintExceeded, machines: notCarried.map(({ machine }) => machine) })),
            tap(({ machines }) =>
                console.warn(
                    `${url} will not carry ${machines.length} wssOnly subscription(s) (constraint exceeded: ${constraintExceeded}); the app will not work as it should.`
                )
            )
        );

    const warnings$ = connectable(
        merge(warningsFor$(wssOnlyWithoutASeat$, 'subscriptionCount'), warningsFor$(wssOnlyOverThePushLimit$, 'pushes')),
        { connector: () => new Subject<SeatWarning>(), resetOnDisconnect: false }
    );

    const overwhelmed$ = combineLatest([cutRecently$, wssOnlyWithoutASeat$, wssOnlyOverThePushLimit$]).pipe(
        map(([cut, withoutASeat, overThePushLimit]) => cut || withoutASeat.length > 0 || overThePushLimit.length > 0),
        distinctUntilChanged()
    );

    const metrics$: Observable<WebSocketSeatPoolMetrics> = allSubscriptionActivity$.pipe(
        filter((activity) => 'received' in activity),
        bufferTime(1000),
        withLatestFrom(seatRequests$, subscriptionsWithASeat$, socketSubscriptions$, assumedMaxSubscriptionCount$),
        map(([pushes, requests, withASeat, open, count]) => ({
            seatRequests: requests.length,
            subscriptionsWithASeat: withASeat.size,
            socketSubscriptions: open.size,
            assumedMaxSubscriptionCount: count,
            pushesPerSecond: pushes.length,
        })),
        share()
    );

    const connections = [
        seatRequests$.connect(),
        socketSubscriptions$.connect(),
        pushRatesOfSubscriptionsWithASeat$.connect(),
        cuts$.connect(),
        assumedMaxSubscriptionCount$.connect(),
        busiestSubscriptionsMovedToHttp$.connect(),
        pushesPerSecondAtCuts$.connect(),
        wssOnlyNotCarriedForPushes$.connect(),
        cutRecently$.connect(),
        subscriptionsWithASeat$.connect(),
        allSubscriptionActivity$.connect(),
        warnings$.connect(),
    ];

    return {
        askForSeat$,
        overwhelmed$,
        warnings$: warnings$ as Observable<SeatWarning>,
        metrics$,
        release: (reason: string) => released.next(reason),
        close: () => {
            connections.reverse().forEach((connection) => connection.unsubscribe());
            requestChanges.complete();
        },
    };
}

/** The seat pool of one URL. */
export type WebSocketSeatPool<TSubscription> = ReturnType<typeof websocketSeatPool<unknown, TSubscription>>;

/**
 * What a transport gives for its subscriptions to reach an endpoint over a
 * websocket: the contract every websocket transport fills, as
 * `GrantedTransport` is for requests on http.
 *
 * @template T The socket's messages.
 * @template TClient The transport's client.
 * @template TSubscription What its client subscribes to.
 */
export interface PooledTransport<T, TClient, TSubscription> {
    /** Its client for one URL and the machine it is made for, every subscription of which goes through `subscribe$`. */
    clientOn: (socket: ReconnectingWebSocketSubject<T>, url: string, subscribe$: PooledSubscribe<TSubscription>, machine: RunningMachine) => TClient;
    /**
     * One subscription on the socket numbered `socketNumber` (as `serving$` numbers them): made on that socket, it
     * emits `acknowledged` when the endpoint accepts it, then each push; it errors when the endpoint refuses it; when
     * it ends, it is unmade on that same socket, so nothing it sends reaches another one.
     */
    subscriptionOnSocket$: (
        socket: ReconnectingWebSocketSubject<T>,
        socketNumber: number,
        subscription: TSubscription
    ) => Observable<SubscriptionEvent<unknown>>;
    /** Whether the socket closing, as the transport failed, indicates it held too many subscriptions, by what the endpoints send. */
    closeIndicatesTooManySubscriptions: (failure: TransportFailure) => boolean;
    /** Whether a message received indicates a subscribe was refused for too many subscriptions, by what the endpoints send. */
    replyIndicatesTooManySubscriptions: (message: T) => boolean;
    /** Whether the socket closing, as the transport failed, indicates it was sent too many pushes, by what the endpoints send. */
    closeIndicatesTooManyPushes: (failure: TransportFailure) => boolean;
    /** Whether a message received indicates the socket is sent too many pushes, by what the endpoints send. */
    messageIndicatesTooManyPushes: (message: T) => boolean;
}

/**
 * A websocket's seat pools, one per URL it connects to, and its transport's
 * clients over them: one client per URL and machine, every subscription of
 * which asks that URL's pool for a seat on that machine's behalf. It is the
 * only way to the pools, so every subscription on the socket has a seat,
 * whatever the transport. The websocket's counterpart of `grantedClients`.
 *
 * @param socket The reconnecting websocket.
 * @param transport The transport's client, its one subscription on one socket, and what too many looks like to it.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @returns
 *   - `clientOf(url, machine)`: the transport's client for the URL, its subscriptions on the machine's behalf.
 *   - `overwhelmedOf(url)`: whether the URL's pool says the connection is over the endpoint's limit and unstable.
 *   - `metricsOf(url)`: each second's measurements of the URL's pool.
 *   - `warningsOf(url)`: the `wssOnly` subscriptions the URL's endpoint will not carry, as they change.
 *   - `release(url, reason)`: tells every asker of the URL's pool it is done with, and why, and forgets its clients.
 *   - `close()`: stops every pool.
 */
export function pooledClients<T, TClient, TSubscription>(
    socket: ReconnectingWebSocketSubject<T>,
    transport: PooledTransport<T, TClient, TSubscription>,
    networkConnectionProbe: Pick<ConnectionProbeMachine, 'event$'>
) {
    const evidenceOfTooManySubscriptions$ = merge(
        socket.transportFailures$.pipe(filter(transport.closeIndicatesTooManySubscriptions)),
        socket.channel.received$.pipe(filter(({ message }) => transport.replyIndicatesTooManySubscriptions(message)))
    );
    const evidenceOfTooManyPushes$ = merge(
        socket.transportFailures$.pipe(filter(transport.closeIndicatesTooManyPushes)),
        socket.channel.received$.pipe(filter(({ message }) => transport.messageIndicatesTooManyPushes(message)))
    );
    const poolsByUrl = new Map<string, WebSocketSeatPool<TSubscription>>();
    const poolOf = (url: string): WebSocketSeatPool<TSubscription> => {
        const made = poolsByUrl.get(url);
        if (made !== undefined) return made;
        const pool = websocketSeatPool<T, TSubscription>(
            socket,
            url,
            networkConnectionProbe,
            evidenceOfTooManySubscriptions$,
            evidenceOfTooManyPushes$,
            (socketNumber, subscription) => transport.subscriptionOnSocket$(socket, socketNumber, subscription)
        );
        poolsByUrl.set(url, pool);
        return pool;
    };
    const clients = new Map<string, WeakMap<RunningMachine, TClient>>();
    const clientOf = (url: string, machine: RunningMachine): TClient => {
        const byMachine = clients.get(url) ?? new WeakMap<RunningMachine, TClient>();
        clients.set(url, byMachine);
        const made = byMachine.get(machine);
        if (made !== undefined) return made;
        const client = transport.clientOn(socket, url, (subscription, mode) => poolOf(url).askForSeat$(subscription, mode, machine), machine);
        byMachine.set(machine, client);
        return client;
    };
    return {
        clientOf,
        overwhelmedOf: (url: string) => poolOf(url).overwhelmed$,
        metricsOf: (url: string) => poolOf(url).metrics$,
        warningsOf: (url: string) => poolOf(url).warnings$,
        release: (url: string, reason: string) => {
            const pool = poolsByUrl.get(url);
            poolsByUrl.delete(url);
            clients.delete(url);
            pool?.release(reason);
            pool?.close();
        },
        close: () => {
            for (const pool of poolsByUrl.values()) pool.close();
            poolsByUrl.clear();
        },
    };
}

/** A websocket's seat pools and its transport's clients over them. */
export type PooledClients<TClient> = ReturnType<typeof pooledClients<unknown, TClient, unknown>>;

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
    EMPTY,
    endWith,
    filter,
    finalize,
    map,
    merge,
    mergeMap,
    NEVER,
    type Observable,
    of,
    pairwise,
    ReplaySubject,
    retry,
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
import { type ChannelClose, type ReceivedMessage } from './channel2.js';
import { type TransportFailure, closeTransportFailure } from '../../probe/check2.js';
import { type ConnectionProbeMachine } from '../../probe/connectionProbe.impl2.js';

/**
 * How much a subscription needs a seat in the pool, from the API method's
 * transport support for the pool's transport: `only` when the method takes
 * pushes only through the transports it lists and this is one of them,
 * `prefer` when it lists this transport first, and `any` otherwise.
 */
export type SeatPriority = 'only' | 'prefer' | 'any';

/** The order seats are given in: every `only` subscription first, then `prefer`, then `any`. */
const SEATING_ORDER: readonly SeatPriority[] = ['only', 'prefer', 'any'];

/**
 * How long the channel has to go without a cut before it counts as not cut
 * recently. Endpoints let a socket run 28 to 60 s before cutting it again
 * (WEBSOCKET-LIMITS.md), so the window is longer than that.
 */
const QUIET_WINDOW_MS = 90_000;

/**
 * How far, in positions, a subscription's lag can move from the chain's
 * clock alone: the clock places the chain within one position while it
 * tracks, so two of its readings can differ by two. A lag that grew by more
 * grew because the subscription's pushes fell behind.
 */
const LAG_CHANGE_THE_CLOCK_EXPLAINS = 2n;

/** The endpoint accepted a subscription on the session. */
export interface SubscriptionAcknowledged {
    kind: 'acknowledged';
}

/** A push for a subscription on the session. */
export interface SubscriptionNotification<TPush> {
    kind: 'notification';
    result: TPush;
}

/** What one subscription brings on one session: the endpoint accepting it there, then each push. */
export type SubscriptionEvent<TPush> = SubscriptionAcknowledged | SubscriptionNotification<TPush>;

/** The asker has a seat. */
export interface SeatedSubscriptionHasSeat {
    kind: 'hasSeat';
}

/** The asker has no seat. */
export interface SeatedSubscriptionNoSeat {
    kind: 'noSeat';
}

/** The endpoint accepted the subscription on a session. */
export interface SeatedSubscriptionAcknowledged {
    kind: 'acknowledged';
}

/** A subscribe failed without the endpoint refusing it; it is not accepted until it is made again and acknowledged. */
export interface SeatedSubscriptionUnacknowledged {
    kind: 'unacknowledged';
}

/** A push for the subscription. */
export interface SeatedSubscriptionReceived<TEvent> {
    kind: 'received';
    event: TEvent;
}

/**
 * What the asker of a seat sees: whether it has a seat, as that changes, and
 * while it has one, the endpoint accepting its subscription on each session,
 * each subscribe that failed without the endpoint refusing it (no answer in
 * time, or a wallet error that is no refusal), after which it is not
 * accepted until it is made again and acknowledged, and each push for it.
 */
export type SeatedSubscriptionEvent<TEvent> =
    | SeatedSubscriptionHasSeat
    | SeatedSubscriptionNoSeat
    | SeatedSubscriptionAcknowledged
    | SeatedSubscriptionUnacknowledged
    | SeatedSubscriptionReceived<TEvent>;

/**
 * How long a subscribe that got no answer, or failed without the endpoint
 * refusing it, waits before it is made again on the same session: doubling
 * from the first wait to the longest.
 */
const UNANSWERED_FIRST_WAIT_MS = 1_000;
const UNANSWERED_LONGEST_WAIT_MS = 30_000;

/** Thrown when an endpoint (a node, a wallet) refuses a subscription, with the code it refused it with, if it gave one. */
export class SubscriptionRefusedError extends Error {
    /**
     * @param message Why it was refused.
     * @param code The code the endpoint refused it with, if it gave one.
     */
    constructor(
        message: string,
        readonly code?: number
    ) {
        super(message);
        this.name = 'SubscriptionRefusedError';
    }
}

/** Thrown to every asker of a pool once it is released: the channel moved on, and the asker asks the pool of where it went. */
export class SeatPoolReleasedError extends Error {
    /**
     * @param reason Why the pool was released.
     */
    constructor(reason: string) {
        super(reason);
        this.name = 'SeatPoolReleasedError';
    }
}

/**
 * How one subscription's push, as the endpoint sent it, becomes the push the
 * subscription is for: the push, or `undefined` for one of no shape it knows,
 * which is dropped with a warning. Pushes come from outside, so they are
 * checked, not assumed.
 */
export type PushDecode<TPush> = (sent: unknown) => TPush | undefined;

/**
 * How a raw client's subscriptions ask the pool for a seat, on the asking
 * machine's behalf. The subscription is made on the channel only while it
 * has a seat, and the pool makes it again on each session that comes to serve.
 */
export type PooledSubscribe<TSubscription> = <TPush>(
    subscription: TSubscription,
    decodePush: PushDecode<TPush>,
    priority: SeatPriority
) => Observable<SeatedSubscriptionEvent<TPush>>;

/**
 * One push as its subscription reads it, where it arrives from the endpoint.
 * A push of no shape the subscription knows is dropped with a warning, never
 * an error: an error would end the subscription and give up its seat, for
 * one push.
 *
 * @param sent The push as the endpoint sent it.
 * @param decodePush How the subscription reads its pushes.
 * @param endpoint The endpoint it came from, for the warning.
 * @returns The push, or `undefined` for one of no shape the subscription knows.
 */
export const decodedPush = <TPush>(sent: unknown, decodePush: PushDecode<TPush>, endpoint: string): TPush | undefined => {
    const push = decodePush(sent);
    if (push === undefined) console.warn(`${endpoint} sent a push of no known shape for a subscription, which was dropped.`);
    return push;
};

/**
 * A channel whose subscriptions a pool seats: a websocket, whose sessions
 * are its sockets, or a wallet, whose sessions are each stretch it serves.
 *
 * @template TMessage What the channel receives.
 */
export interface PoolChannel<TMessage> {
    /** What the channel connects to, as it changes: a websocket's URL, a wallet's `urn:uuid:` URI. */
    uri$: Observable<string>;
    /** Each session's number, each time the channel comes to serve over it. */
    serving$: Observable<number>;
    /** Each session ending, and how; our own closes included. */
    closes$: Observable<ChannelClose>;
    /** Every message received. */
    received$: Observable<ReceivedMessage<TMessage>>;
}

/** Which constraint the endpoint cut us for: how many subscriptions we had on the channel, or how much they pushed. */
export type ConstraintExceeded = 'subscriptionCount' | 'pushes';

/** What is measured on one pool each second. */
export interface SeatPoolMetrics {
    /** The subscriptions asking for a seat. */
    seatRequests: number;
    /** The subscriptions with a seat. */
    subscriptionsWithASeat: number;
    /** The subscriptions open on the channel: each one the endpoint accepted on the session serving now. */
    sessionSubscriptions: number;
    /** The most subscriptions we put on the channel; `Infinity` before a cut sets one. */
    assumedMaxSubscriptionCount: number;
    /** The pushes this second, from every subscription on the channel together. */
    pushesPerSecond: number;
    /**
     * The greatest lag among the subscriptions with a seat: how many slots
     * or blocks the chain's current one is past the one its newest push is
     * about. `undefined` until the chain's clock gives where the chain is,
     * and for subscriptions whose pushes are about no position.
     */
    greatestLag: bigint | undefined;
}

/** The `only` subscriptions the endpoint will not carry: the app will not work as it should. */
export interface SeatWarning {
    /** The endpoint: a websocket's URL, a wallet's `urn:uuid:` URI. */
    uri: string;
    /** Which constraint the endpoint cut us for. */
    constraintExceeded: ConstraintExceeded;
    /** The machines whose `only` subscriptions the endpoint will not carry. */
    tenantMachines: readonly RunningMachine[];
}

/**
 * One subscription asking for a seat: its activity while it has one, its priority, the machine that asked, its pushes
 * per second, and its lag: how many positions the chain's current one, from its clock, is past the one its
 * newest push is about. The lag has no value until both are known, and none for a subscription whose pushes are about
 * no position.
 */
interface SeatRequest {
    activity$: Observable<SubscriptionActivity>;
    priority: SeatPriority;
    tenantMachine: RunningMachine;
    pushesPerSecond$: Observable<number>;
    lag$: Observable<bigint>;
}

/** The endpoint accepted a subscription with a seat on the session. */
interface ActivityAcknowledged {
    request: SeatRequest;
    acknowledged: true;
}

/** A subscribe of a subscription with a seat failed without the endpoint refusing it. */
interface ActivityUnacknowledged {
    request: SeatRequest;
    unacknowledged: true;
}

/** A push arrived for a subscription with a seat. */
interface ActivityPushed<TPushed> {
    request: SeatRequest;
    pushed: TPushed;
}

/** The endpoint refused a subscription with a seat. */
interface ActivityFailed {
    request: SeatRequest;
    failed: unknown;
}

/** A subscription with a seat came off the channel. */
interface ActivityEnded {
    request: SeatRequest;
    ended: true;
}

/**
 * What happened to a subscription with a seat: the endpoint accepted it on
 * the session, a push arrived for it, the endpoint refused it, or it came off
 * the channel.
 *
 * @template TPushed What a push arrives as: the push itself for its asker, where it is about for the pool.
 */
type ActivityOf<TPushed> = ActivityAcknowledged | ActivityUnacknowledged | ActivityPushed<TPushed> | ActivityFailed | ActivityEnded;

/** The position a push is about, if it is about one. */
interface PushPosition {
    position: bigint | undefined;
}

/** A push as its asker reads it, and the position it is about. */
interface ArrivedPush<TPush> {
    push: TPush;
    position: bigint | undefined;
}

/** A subscription's activity as the pool follows it: each push by the position it is about. */
type SubscriptionActivity = ActivityOf<PushPosition>;

/** A subscription on the channel and its pushes per second. */
interface PushRate {
    request: SeatRequest;
    rate: number;
}

/** A cut for too many subscriptions, with each subscription with a seat and its pushes per second at the cut. */
interface SubscriptionCountCut {
    pushRates: readonly PushRate[];
    constraintExceeded: 'subscriptionCount';
    assumedMaxSubscriptionCount: number;
}

/** A cut for pushes, with each subscription with a seat and its pushes per second at the cut. */
interface PushesCut {
    pushRates: readonly PushRate[];
    constraintExceeded: 'pushes';
    /** The subscription cut: the busiest `any`, or the busiest `prefer` when no `any` is on the channel. */
    busiestSubscriptionCut: SeatRequest | undefined;
    /** The `only` subscriptions the endpoint will not carry. They are never cut. */
    onlyNotCarried: readonly SeatRequest[];
}

/** Each cut, what it tells us, and each subscription with a seat with its pushes per second when the endpoint cut us. */
type Cut = SubscriptionCountCut | PushesCut;

/** A subscription started asking for a seat. */
interface SeatRequestJoined {
    joined: SeatRequest;
}

/** A subscription gave up its seat request. */
interface SeatRequestLeft {
    left: SeatRequest;
}

/** A subscription's lag, and the lowest it has had on the session. */
interface LagOnSession {
    lowest: bigint;
    lag: bigint;
}

/** What the cuts have taken off the channel: the most subscriptions we put on it, and the busiest ones moved off. */
interface Limits {
    assumedMaxSubscriptionCount: number;
    busiestSubscriptionsMovedOff: readonly SeatRequest[];
}

/** A cut, as the limits follow it. */
interface LimitsCut {
    cut: Cut;
}

/** The quiet window passed after a cut, with whether some subscription is waiting for a seat. */
interface QuietAgain {
    quietAgain: true;
    waiting: boolean;
}

/** A subscription's newest push's position. */
interface NewestPosition {
    request: SeatRequest;
    position: bigint | undefined;
}

const UNLIMITED: Limits = { assumedMaxSubscriptionCount: Infinity, busiestSubscriptionsMovedOff: [] };

/**
 * The busiest subscription among those given: the one with the most pushes per second, at one priority, or at any.
 *
 * @param rates The subscriptions and their pushes per second.
 * @param priority The priority to look at; every priority when left out.
 * @returns The busiest, or `undefined` when none is at that priority.
 */
const busiestSeatRequest = (rates: readonly PushRate[], priority?: SeatPriority): SeatRequest | undefined =>
    rates
        .filter(({ request }) => priority === undefined || request.priority === priority)
        .reduce<PushRate | undefined>((busiest, next) => (busiest === undefined || next.rate > busiest.rate ? next : busiest), undefined)
        ?.request;

/**
 * The subscriptions with a seat:
 *
 * - An `only` subscription that has a seat keeps it, even when the assumed
 *   max subscription count goes down.
 * - The seats left under the count go to the other `only` ones first, in the
 *   order asked, then `prefer`, then `any`, leaving out the busiest
 *   subscriptions moved off the channel. An `only` that asks when the seats
 *   are full gets none.
 * - `prefer` and `any` are each ordered from the lightest to the heaviest by
 *   their pushes per second at the cuts. So when the count goes down, the
 *   heaviest `any` loses its seat first, then the heaviest `prefer`.
 * - A subscription that has not been on the channel at a cut has no pushes
 *   recorded. It goes after the others at its priority, so it never takes the
 *   seat of one already seated. Equal ones keep the order asked.
 *
 * @param seatRequests The subscriptions asking for a seat, in the order asked.
 * @param assumedMaxSubscriptionCount The most subscriptions we put on the channel.
 * @param busiestSubscriptionsMovedOff The busiest subscriptions taken off the channel because it was cut for pushes.
 * @param pushesPerSecondAtCuts Each subscription's pushes per second at the last cut it was on the channel for.
 * @param withASeat The subscriptions with a seat now.
 * @returns The subscriptions with a seat next.
 */
const seatingForRates = (
    seatRequests: readonly SeatRequest[],
    assumedMaxSubscriptionCount: number,
    busiestSubscriptionsMovedOff: readonly SeatRequest[],
    pushesPerSecondAtCuts: ReadonlyMap<SeatRequest, number>,
    withASeat: ReadonlySet<SeatRequest>
): ReadonlySet<SeatRequest> => {
    const onlyKeepingTheirSeats = seatRequests.filter((request) => request.priority === 'only' && withASeat.has(request));
    const inSeatingOrder = SEATING_ORDER.flatMap((priority) => {
        const atPriority = seatRequests.filter(
            (request) =>
                request.priority === priority && !onlyKeepingTheirSeats.includes(request) && !busiestSubscriptionsMovedOff.includes(request)
        );
        return priority === 'only'
            ? atPriority
            : atPriority.sort((a, b) => (pushesPerSecondAtCuts.get(a) ?? Infinity) - (pushesPerSecondAtCuts.get(b) ?? Infinity));
    });
    const seatsLeft = Math.max(0, assumedMaxSubscriptionCount - onlyKeepingTheirSeats.length);
    return new Set([...onlyKeepingTheirSeats, ...inSeatingOrder.slice(0, seatsLeft)]);
};

/** Whether two sets hold the same members. */
const sameMembers = <TMember>(a: ReadonlySet<TMember>, b: ReadonlySet<TMember>): boolean =>
    a.size === b.size && [...a].every((member) => b.has(member));

/** Whether two lists hold the same members in the same order. */
const sameList = <TMember>(a: readonly TMember[], b: readonly TMember[]): boolean =>
    a.length === b.length && a.every((member, i) => b[i] === member);

/**
 * The seat pool of one URI. Its owner ends it with `stop()`.
 *
 * @template TSubscription What its raw client subscribes to.
 */
export interface SeatPool<TSubscription> {
    /**
     * Subscribing asks for a seat, unsubscribing gives it up. Emits `hasSeat` or `noSeat` as that changes, and while
     * it has a seat, `acknowledged` each time the endpoint accepts the subscription on a session and each push for it;
     * errors when the endpoint refuses it, or with `SeatPoolReleasedError` when the pool is released.
     */
    askForSeat$: <TPush>(
        subscription: TSubscription,
        decodePush: PushDecode<TPush>,
        priority: SeatPriority,
        tenantMachine: RunningMachine
    ) => Observable<SeatedSubscriptionEvent<TPush>>;
    /** True while the channel was cut recently or a warning stands. */
    overwhelmed$: Observable<boolean>;
    /** Each change in the `only` subscriptions the endpoint will not carry. */
    warnings$: Observable<SeatWarning>;
    /** Each second's measurements. */
    metrics$: Observable<SeatPoolMetrics>;
    /** Tells every asker the pool is done with, now and later, and why. */
    release: (reason: string) => void;
    /** Stops seating and subscribing. */
    stop: () => void;
}

/**
 * The seat pool of one URI a channel connects to (a websocket's URL, a
 * wallet's `urn:uuid:` URI): the only way a subscription gets onto the channel. An
 * endpoint limits how many subscriptions a channel can have and how much
 * they push, and cuts the channel when we go over, so the pool decides which
 * subscriptions go on the channel, and every other one is kept current
 * another way (the next transport in its order, or polling). It owns each
 * subscription's life on the channel.
 *
 * - Seats go to `only` subscriptions first, then `prefer`, then `any`, up to
 *   the assumed max subscription count, leaving out the busiest
 *   subscriptions moved off the channel.
 * - A subscription lives only on the session it was made on. So the pool
 *   makes each one with a seat on each session that comes to serve this URI,
 *   through the transport's `subscriptionOnSession$`, ends it when that
 *   session closes, whoever closed it, and makes it again on the next one.
 *   Its seat and its pushes at the cuts stay with it throughout, and nothing
 *   the asker sees ends because a session did.
 * - The endpoint refusing a subscribe because there are too many
 *   subscriptions is a cut, not a refusal of that subscription: it is made
 *   again on the same session once the cut leaves room for it, or it loses
 *   its seat. Any other refusal reaches the asker as an error.
 * - It counts from its own runs: a subscription is open on the session from
 *   the endpoint accepting it there, and every push is counted toward push
 *   volume.
 * - Each cut lowers what we put on the channel:
 *   - The endpoint tells us there are too many subscriptions, by closing the
 *     session or by refusing a subscribe: the assumed max subscription
 *     count becomes how many were open on the session.
 *   - The session closes without a reason: if the network's next check
 *     passes, the internet was up and the endpoint cut us. If some
 *     subscription's lag grew on the session by more than the chain's clock
 *     alone explains, its pushes fell behind before the cut, so the endpoint
 *     cut us for pushes, as when it tells us. Otherwise it cut us for the
 *     count, and the assumed max subscription count becomes one fewer than
 *     were open on the session. If the check fails, the internet was down,
 *     and nothing changes.
 *   - The endpoint tells us the pushes are too much: the busiest `any`
 *     subscription, the one with the most pushes per second, is moved off
 *     the channel, or the busiest `prefer` when no `any` is on it.
 * - The channel is cut recently from each cut until the quiet window passes
 *   without another.
 * - An overload can be transient, so each time the quiet window passes after
 *   a cut, one seat a cut took comes back: the busiest subscription moved
 *   off most recently, or else, while some subscription is waiting for a
 *   seat, one more under the assumed max subscription count. If the
 *   endpoint cuts us again, that cut takes it back off.
 * - `only` subscriptions are never cut. The endpoint will not carry them when
 *   the assumed max subscription count leaves them without a seat, when one
 *   is the busiest subscription on the channel at a pushes cut, or when a
 *   pushes cut finds no `any` or `prefer` left to cut. Then a warning names
 *   them, on `warnings$` and with `console.warn`.
 * - When the channel connects to another URI, the pool is released, as the
 *   grants are on http: every asker is told why (`SeatPoolReleasedError`),
 *   and asks again for the URI the channel now connects to.
 *
 * @param channel The channel's URI, sessions, closes and messages.
 * @param uri The URI this pool is for.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param evidenceOfTooManySubscriptions$ The transport's evidence, from the channel, that the endpoint told us there
 *   are too many subscriptions.
 * @param evidenceOfTooManyPushes$ The transport's evidence that the endpoint told us the pushes are too much.
 * @param subscriptionOnSession$ The transport's one subscription on one session: made on the session numbered as
 *   given, it emits `acknowledged` when the endpoint accepts it, then each push as `decodePush` reads it; it errors
 *   when the endpoint refuses it, and is unmade on that same session when it ends.
 * @param refusalIndicatesTooManySubscriptions Whether a refusal of a subscribe says there are too many subscriptions.
 * @param pushPosition The position a push is about, by the transport, if it is about one.
 * @param chainPosition$ The chain's current position, from its clock (spec 9.6), as it moves.
 * @returns The pool. Its owner ends it with `stop()`.
 */
export function seatPool<TSubscription, TMessage>(
    channel: PoolChannel<TMessage>,
    uri: string,
    networkConnectionProbe: ConnectionProbeMachine,
    evidenceOfTooManySubscriptions$: Observable<TransportFailure>,
    evidenceOfTooManyPushes$: Observable<TransportFailure | ReceivedMessage<TMessage>>,
    subscriptionOnSession$: <TPush>(
        sessionNumber: number,
        subscription: TSubscription,
        decodePush: PushDecode<TPush>
    ) => Observable<SubscriptionEvent<TPush>>,
    refusalIndicatesTooManySubscriptions: (refusal: unknown) => boolean,
    pushPosition: (push: unknown) => bigint | undefined,
    chainPosition$: Observable<bigint>
): SeatPool<TSubscription> {
    /** A stream made hot, replaying its latest value to whoever subscribes later. */
    const replayLatest = <TValue>(source$: Observable<TValue>) =>
        connectable(source$, { connector: () => new ReplaySubject<TValue>(1), resetOnDisconnect: false });

    /** What happens while the channel connects to this pool's URI; nothing from another URI concerns this pool. */
    const atThisUri = <TValue>(source$: Observable<TValue>): Observable<TValue> =>
        source$.pipe(
            withLatestFrom(channel.uri$),
            filter(([, current]) => current === uri),
            map(([value]) => value)
        );

    // Each session's number, each time it comes to serve this URI.
    const servingThisUri$ = atThisUri(channel.serving$).pipe(distinctUntilChanged());

    // Why the pool was released, once it is.
    const released = new ReplaySubject<string>(1);

    // Each subscribe the endpoint refused because there were too many subscriptions on the session.
    const refusedForTooManySubscriptions = new Subject<void>();

    // Each subscribe that failed without the endpoint refusing it, for the subscription it was for.
    const unacknowledged = new Subject<SubscriptionActivity>();

    const requestChanges = new Subject<SeatRequestJoined | SeatRequestLeft>();
    const seatRequests$ = replayLatest(
        requestChanges.pipe(
            scan(
                (requests: readonly SeatRequest[], change: SeatRequestJoined | SeatRequestLeft) =>
                    'joined' in change ? [...requests, change.joined] : requests.filter((request) => request !== change.left),
                []
            ),
            startWith<readonly SeatRequest[]>([])
        )
    );

    // The subscriptions open on the session: each one the endpoint accepted on it, until it is refused or comes off it.
    // Empty again on each session that comes to serve.
    const sessionSubscriptions$ = replayLatest(
        servingThisUri$.pipe(
            switchMap(() =>
                defer(() => allSubscriptionActivity$).pipe(
                    scan((open: ReadonlySet<SeatRequest>, activity: SubscriptionActivity) => {
                        if ('pushed' in activity) return open;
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

    // The subscription on the channel with the most pushes per second, at any priority.
    const busiestSubscription$ = pushRatesOfSubscriptionsWithASeat$.pipe(map((rates) => busiestSeatRequest(rates)));

    // Whether the pushes on the session serving now fell behind the chain: some subscription with a seat has a lag
    // more than the clock alone explains above the lowest it had on the session. False again on each session that
    // comes to serve, and while the chain has no clock or no subscription's pushes are about a position.
    const lagGrewThisSession$: Connectable<boolean> = replayLatest(
        servingThisUri$.pipe(
            switchMap(() =>
                defer(() => subscriptionsWithASeat$).pipe(
                    switchMap((withASeat) =>
                        withASeat.size === 0
                            ? of(false)
                            : combineLatest(
                                  [...withASeat].map((request) =>
                                      request.lag$.pipe(
                                          scan(
                                              (seen: LagOnSession | undefined, lag: bigint): LagOnSession => ({
                                                  lowest: seen === undefined || lag < seen.lowest ? lag : seen.lowest,
                                                  lag,
                                              }),
                                              undefined
                                          ),
                                          map((seen) => seen !== undefined && seen.lag - seen.lowest > LAG_CHANGE_THE_CLOCK_EXPLAINS),
                                          startWith(false)
                                      )
                                  )
                              ).pipe(map((grew) => grew.some(Boolean)))
                    )
                )
            ),
            startWith(false),
            distinctUntilChanged()
        )
    );

    const closedWithoutAReason$ = atThisUri(channel.closes$.pipe(filter((close) => close.closed === 'lostWithoutCloseFrame')));

    // How many were open on the session when the endpoint told us there were too many, as a cut.
    const tooManySubscriptionsCut = <TEvidence>(source$: Observable<TEvidence>): Observable<Cut> =>
        source$.pipe(
            withLatestFrom(sessionSubscriptions$, pushRatesOfSubscriptionsWithASeat$),
            map(
                ([, open, pushRates]): Cut => ({
                    constraintExceeded: 'subscriptionCount',
                    assumedMaxSubscriptionCount: open.size,
                    pushRates,
                })
            )
        );

    /**
     * A cut for pushes: the busiest `any` is cut, or the busiest `prefer` when no `any` is on the channel. `only` is
     * never cut: the endpoint will not carry it when it is the busiest on the channel, or when no `any` or `prefer` was
     * left to cut.
     *
     * @param busiest The subscription on the channel with the most pushes per second, at any priority.
     * @param rates The subscriptions with a seat and their pushes per second at the cut.
     * @returns The cut.
     */
    const pushesCut = (busiest: SeatRequest | undefined, rates: readonly PushRate[]): Cut => {
        const busiestSubscriptionCut = busiestSeatRequest(rates, 'any') ?? busiestSeatRequest(rates, 'prefer');
        const onlyOnTheChannel = rates.map(({ request }) => request).filter((request) => request.priority === 'only');
        return {
            pushRates: rates,
            constraintExceeded: 'pushes',
            busiestSubscriptionCut,
            onlyNotCarried: busiest?.priority === 'only' ? [busiest] : busiestSubscriptionCut === undefined ? onlyOnTheChannel : [],
        };
    };

    const cuts$ = connectable(
        merge(
            // Told too many subscriptions, by a close or by refusing a subscribe: the assumed max subscription count is
            // how many were open on the session.
            tooManySubscriptionsCut(atThisUri(evidenceOfTooManySubscriptions$)),
            tooManySubscriptionsCut(refusedForTooManySubscriptions),
            // Closed without a reason, with subscriptions open on the session, if the internet was up. A session with
            // none open was cut for neither. Whether it was up is the network's check forced after the close, which only
            // an answer to a query sent after it passes. When the session's pushes fell behind the chain before the
            // close, the endpoint cut us for pushes; otherwise for the count, one fewer than were open on the session.
            // The push rates and the lag are the ones at the close.
            closedWithoutAReason$.pipe(
                withLatestFrom(sessionSubscriptions$, pushRatesOfSubscriptionsWithASeat$, busiestSubscription$, lagGrewThisSession$),
                filter(([, open]) => open.size > 0),
                switchMap(([, open, pushRates, busiest, lagGrew]) =>
                    networkConnectionProbe.checkNow().pipe(
                        filter(({ passed }) => passed),
                        map(
                            (): Cut =>
                                lagGrew
                                    ? pushesCut(busiest, pushRates)
                                    : {
                                          constraintExceeded: 'subscriptionCount',
                                          assumedMaxSubscriptionCount: Math.max(0, open.size - 1),
                                          pushRates,
                                      }
                        )
                    )
                )
            ),
            // Told the pushes are too much.
            atThisUri(evidenceOfTooManyPushes$).pipe(
                withLatestFrom(busiestSubscription$, pushRatesOfSubscriptionsWithASeat$),
                map(([, busiest, rates]) => pushesCut(busiest, rates))
            )
        ),
        { connector: () => new Subject<Cut>(), resetOnDisconnect: false }
    );

    // Each time the quiet window passes after a cut, the endpoint has calmed down, as an overload can be transient, so
    // one seat a cut took is tried again, with whether some subscription is waiting for a seat at that moment.
    const quietAgain$: Observable<QuietAgain> = defer(() => cutRecently$).pipe(
        pairwise(),
        filter(([wasCutRecently, isCutRecently]) => wasCutRecently && !isCutRecently),
        withLatestFrom(
            defer(() => seatRequests$),
            defer(() => subscriptionsWithASeat$)
        ),
        map(([, requests, withASeat]): QuietAgain => ({ quietAgain: true, waiting: requests.some((request) => !withASeat.has(request)) }))
    );

    // Each cut takes seats off the channel. Each time the quiet window passes after one, a seat comes back: the busiest
    // subscription moved off most recently, or else, while some subscription is waiting for a seat, one more under the
    // assumed max subscription count. If the endpoint cuts us again, that cut takes it back off. A subscription that
    // gave up its seat request is no longer moved off.
    const limits$: Connectable<Limits> = replayLatest(
        merge(
            cuts$.pipe(map((cut): LimitsCut => ({ cut }))),
            quietAgain$,
            requestChanges.pipe(filter((change) => 'left' in change))
        ).pipe(
            scan((limits: Limits, event: LimitsCut | QuietAgain | SeatRequestLeft): Limits => {
                if ('left' in event)
                    return {
                        ...limits,
                        busiestSubscriptionsMovedOff: limits.busiestSubscriptionsMovedOff.filter((request) => request !== event.left),
                    };
                if ('cut' in event) {
                    const { cut } = event;
                    if (cut.constraintExceeded === 'subscriptionCount')
                        return { ...limits, assumedMaxSubscriptionCount: cut.assumedMaxSubscriptionCount };
                    return cut.busiestSubscriptionCut === undefined
                        ? limits
                        : { ...limits, busiestSubscriptionsMovedOff: [...limits.busiestSubscriptionsMovedOff, cut.busiestSubscriptionCut] };
                }
                if (limits.busiestSubscriptionsMovedOff.length > 0)
                    return { ...limits, busiestSubscriptionsMovedOff: limits.busiestSubscriptionsMovedOff.slice(0, -1) };
                if (event.waiting && Number.isFinite(limits.assumedMaxSubscriptionCount))
                    return { ...limits, assumedMaxSubscriptionCount: limits.assumedMaxSubscriptionCount + 1 };
                return limits;
            }, UNLIMITED),
            startWith(UNLIMITED)
        )
    );

    const assumedMaxSubscriptionCount$ = replayLatest(
        limits$.pipe(
            map((limits) => limits.assumedMaxSubscriptionCount),
            distinctUntilChanged()
        )
    );

    const busiestSubscriptionsMovedOff$ = replayLatest(
        limits$.pipe(
            map((limits) => limits.busiestSubscriptionsMovedOff),
            distinctUntilChanged(sameList)
        )
    );

    // Each subscription's pushes per second at the last cut it was on the channel for. Seating sorts by these, so the
    // order changes only at a cut, never because a subscription stopped pushing when it lost its seat.
    const pushesPerSecondAtCuts$ = replayLatest(
        merge(cuts$, requestChanges.pipe(filter((change) => 'left' in change))).pipe(
            scan((atCuts: ReadonlyMap<SeatRequest, number>, event: Cut | SeatRequestLeft) => {
                const next = new Map(atCuts);
                if ('left' in event) next.delete(event.left);
                else event.pushRates.forEach(({ request, rate }) => next.set(request, rate));
                return next;
            }, new Map<SeatRequest, number>()),
            startWith<ReadonlyMap<SeatRequest, number>>(new Map<SeatRequest, number>())
        )
    );

    // The `only` subscriptions that exceed the pushes constraint, from the last pushes cut. If the busiest subscription
    // on the channel was `only`, it is that one. If there was no `any` or `prefer` left to cut, it is every `only` one.
    const onlyNotCarriedForPushes$ = replayLatest(
        cuts$.pipe(
            filter((cut) => cut.constraintExceeded === 'pushes'),
            map((cut) => cut.onlyNotCarried),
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

    const subscriptionsWithASeat$: Connectable<ReadonlySet<SeatRequest>> = replayLatest(
        combineLatest([seatRequests$, assumedMaxSubscriptionCount$, busiestSubscriptionsMovedOff$, pushesPerSecondAtCuts$]).pipe(
            scan(
                (
                    withASeat: ReadonlySet<SeatRequest>,
                    [requests, count, moved, atCuts]: [readonly SeatRequest[], number, readonly SeatRequest[], ReadonlyMap<SeatRequest, number>]
                ) => seatingForRates(requests, count, moved, atCuts, withASeat),
                new Set<SeatRequest>()
            ),
            distinctUntilChanged(sameMembers)
        )
    );

    // Room on the session for one more subscription: fewer open on it than the assumed max subscription count.
    const room$ = combineLatest([sessionSubscriptions$, assumedMaxSubscriptionCount$]).pipe(
        filter(([open, count]) => open.size < count),
        take(1)
    );

    /**
     * One subscription's activity, from when it gets a seat until it loses it.
     * A subscription lives only on the session it was made on, so it is made
     * on each session that comes to serve this URI and ended when that session
     * closes, whoever closed it. Ending it as its session closes comes before
     * anything the closing session fails it with, so a failure that does reach
     * here came while its session was up:
     *
     * - A refusal for too many subscriptions is a cut, and the subscription is
     *   made again on the same session once there is room.
     * - Any other refusal (`SubscriptionRefusedError`) reaches the asker.
     * - A failure that is no refusal (no answer in time, a wallet error that
     *   is no refusal) tells the asker it is not accepted (`unacknowledged`),
     *   so its machine falls back while it waits, and makes it again on the
     *   same session after a wait that doubles each time, from 1 s to 30 s.
     *
     * @param request The subscription.
     * @param session$ How it is made on one session: its pushes as its asker reads them.
     * @returns The endpoint accepting it on each session, each push for it with the position it is about, or how
     *   the endpoint refused it, then that it came off the channel.
     */
    const subscriptionActivity$ = <TPush>(
        request: SeatRequest,
        session$: (sessionNumber: number) => Observable<SubscriptionEvent<TPush>>
    ): Observable<ActivityOf<ArrivedPush<TPush>>> =>
        servingThisUri$.pipe(
            switchMap((sessionNumber) =>
                defer(() => session$(sessionNumber)).pipe(
                    retry({
                        resetOnSuccess: true,
                        delay: (failure: unknown, failuresInARow: number) => {
                            if (refusalIndicatesTooManySubscriptions(failure)) {
                                refusedForTooManySubscriptions.next();
                                return room$;
                            }
                            if (failure instanceof SubscriptionRefusedError) return throwError(() => failure);
                            unacknowledged.next({ request, unacknowledged: true });
                            return timer(Math.min(UNANSWERED_FIRST_WAIT_MS * 2 ** (failuresInARow - 1), UNANSWERED_LONGEST_WAIT_MS));
                        },
                    }),
                    map(
                        (event): ActivityOf<ArrivedPush<TPush>> =>
                            event.kind === 'acknowledged'
                                ? { request, acknowledged: true }
                                : { request, pushed: { push: event.result, position: pushPosition(event.result) } }
                    ),
                    takeUntil(channel.closes$)
                )
            ),
            catchError((failed: unknown) => of<ActivityOf<ArrivedPush<TPush>>>({ request, failed })),
            takeUntil(subscriptionsWithASeat$.pipe(filter((withASeat) => !withASeat.has(request)))),
            endWith<ActivityOf<ArrivedPush<TPush>>>({ request, ended: true })
        );

    // Every subscription's activity, each from when it gets a seat until it loses it, while it asks for one.
    const allSubscriptionActivity$: Connectable<SubscriptionActivity> = connectable(
        merge(
            requestChanges.pipe(
                filter((change) => 'joined' in change),
                mergeMap(({ joined }) =>
                    joined.activity$.pipe(takeUntil(requestChanges.pipe(filter((change) => 'left' in change && change.left === joined))))
                )
            ),
            unacknowledged
        ),
        { connector: () => new Subject<SubscriptionActivity>(), resetOnDisconnect: false }
    );

    const askForSeat$ = <TPush>(
        subscription: TSubscription,
        decodePush: PushDecode<TPush>,
        priority: SeatPriority,
        tenantMachine: RunningMachine
    ): Observable<SeatedSubscriptionEvent<TPush>> =>
        defer(() => {
            // This subscription's activity each time it has a seat, its pushes as its asker reads them. Its asker and the
            // pool share it, so it is made once on the endpoint; the pool follows each push by the position it is
            // about.
            const seatedActivity$: Observable<ActivityOf<ArrivedPush<TPush>>> = defer(() =>
                subscriptionsWithASeat$.pipe(
                    map((withASeat) => withASeat.has(request)),
                    distinctUntilChanged(),
                    filter((hasSeat) => hasSeat),
                    mergeMap(() =>
                        subscriptionActivity$(request, (sessionNumber) => subscriptionOnSession$(sessionNumber, subscription, decodePush))
                    )
                )
            ).pipe(share());
            const request: SeatRequest = {
                activity$: seatedActivity$.pipe(
                    map(
                        (activity): SubscriptionActivity =>
                            'pushed' in activity ? { request: activity.request, pushed: { position: activity.pushed.position } } : activity
                    )
                ),
                priority,
                tenantMachine,
                // Counted from when it asks until it gives up its seat request.
                pushesPerSecond$: defer(() =>
                    allSubscriptionActivity$.pipe(
                        filter((activity) => activity.request === request && 'pushed' in activity),
                        bufferTime(1000),
                        map((pushes) => pushes.length),
                        startWith(0),
                        takeUntil(requestChanges.pipe(filter((change) => 'left' in change && change.left === request)))
                    )
                ).pipe(shareReplay({ bufferSize: 1, refCount: false })),
                // The chain's current position past the newest one its pushes are about, from when it asks until it
                // gives up its seat request.
                lag$: defer(() =>
                    combineLatest([
                        chainPosition$,
                        allSubscriptionActivity$.pipe(
                            filter((activity) => activity.request === request),
                            filter((activity) => 'pushed' in activity),
                            map(({ pushed }) => pushed.position),
                            filter((position) => position !== undefined),
                            scan((newest: bigint, position: bigint) => (position > newest ? position : newest))
                        ),
                    ]).pipe(
                        map(([current, newest]) => current - newest),
                        takeUntil(requestChanges.pipe(filter((change) => 'left' in change && change.left === request)))
                    )
                ).pipe(shareReplay({ bufferSize: 1, refCount: false })),
            };
            const unacknowledged$ = unacknowledged.pipe(
                filter((activity) => activity.request === request),
                filter((activity) => 'unacknowledged' in activity)
            );
            const activity$ = merge(seatedActivity$, unacknowledged$).pipe(
                mergeMap((activity): Observable<SeatedSubscriptionEvent<TPush>> => {
                    if ('acknowledged' in activity) return of({ kind: 'acknowledged' });
                    if ('unacknowledged' in activity) return of({ kind: 'unacknowledged' });
                    if ('pushed' in activity) return of({ kind: 'received', event: activity.pushed.push });
                    if ('failed' in activity) return throwError(() => activity.failed);
                    return EMPTY;
                })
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
            // Once the pool is released, the asker is told why, and asks again for the URI the channel now connects to.
            const release$ = released.pipe(switchMap((reason) => throwError(() => new SeatPoolReleasedError(reason))));
            return merge(activity$, asking$, seat$, release$);
        });

    // The `only` subscriptions the assumed max subscription count leaves without a seat.
    const onlyWithoutASeat$ = combineLatest([seatRequests$, subscriptionsWithASeat$]).pipe(
        map(([requests, withASeat]) => requests.filter((request) => request.priority === 'only' && !withASeat.has(request))),
        distinctUntilChanged(sameList)
    );

    // The `only` subscriptions a pushes cut found the endpoint will not carry, among those still asking for a seat.
    const onlyOverThePushLimit$ = combineLatest([seatRequests$, onlyNotCarriedForPushes$]).pipe(
        map(([requests, notCarried]) => notCarried.filter((request) => requests.includes(request))),
        distinctUntilChanged(sameList)
    );

    /**
     * The warnings for one constraint: each change in the `only` subscriptions it leaves uncarried, while there are any,
     * each also printed with `console.warn`.
     *
     * @param notCarried$ The `only` subscriptions the constraint leaves uncarried.
     * @param constraintExceeded The constraint.
     * @returns The warnings.
     */
    const warningsFor$ = (notCarried$: Observable<readonly SeatRequest[]>, constraintExceeded: ConstraintExceeded): Observable<SeatWarning> =>
        notCarried$.pipe(
            filter((notCarried) => notCarried.length > 0),
            map((notCarried): SeatWarning => ({ uri, constraintExceeded, tenantMachines: notCarried.map(({ tenantMachine }) => tenantMachine) })),
            tap(({ tenantMachines }) =>
                console.warn(
                    `${uri} will not carry ${tenantMachines.length} subscription(s) whose API method takes pushes only through it (constraint exceeded: ${constraintExceeded}); the app will not work as it should.`
                )
            )
        );

    const warnings$ = connectable(
        merge(warningsFor$(onlyWithoutASeat$, 'subscriptionCount'), warningsFor$(onlyOverThePushLimit$, 'pushes')),
        { connector: () => new Subject<SeatWarning>(), resetOnDisconnect: false }
    );
    // Handed out without its `connect()`, which the pool keeps.
    const warningsOut$: Observable<SeatWarning> = warnings$;

    const overwhelmed$ = combineLatest([cutRecently$, onlyWithoutASeat$, onlyOverThePushLimit$]).pipe(
        map(([cut, withoutASeat, overThePushLimit]) => cut || withoutASeat.length > 0 || overThePushLimit.length > 0),
        distinctUntilChanged()
    );

    // Each subscription's newest push's position, from when it asks until it gives up its seat request.
    const newestPositions$ = replayLatest(
        merge(
            allSubscriptionActivity$.pipe(
                filter((activity) => 'pushed' in activity),
                map(({ request, pushed }): NewestPosition => ({ request, position: pushed.position }))
            ),
            requestChanges.pipe(filter((change) => 'left' in change))
        ).pipe(
            scan((newest: ReadonlyMap<SeatRequest, bigint>, event: NewestPosition | SeatRequestLeft) => {
                const next = new Map(newest);
                if ('left' in event) next.delete(event.left);
                else if (event.position !== undefined && event.position > (next.get(event.request) ?? -1n))
                    next.set(event.request, event.position);
                return next;
            }, new Map<SeatRequest, bigint>()),
            startWith<ReadonlyMap<SeatRequest, bigint>>(new Map<SeatRequest, bigint>())
        )
    );

    // The greatest lag among the subscriptions with a seat: the chain's current position past the one their newest
    // push is about. Nothing until the chain's clock says where the chain is.
    const greatestLag$ = combineLatest([chainPosition$, newestPositions$, subscriptionsWithASeat$]).pipe(
        map(([current, newest, withASeat]) =>
            [...withASeat]
                .map((request) => newest.get(request))
                .filter((position) => position !== undefined)
                .reduce<bigint | undefined>((greatest, position) => {
                    const lag = current - position;
                    return greatest === undefined || lag > greatest ? lag : greatest;
                }, undefined)
        ),
        startWith<bigint | undefined>(undefined)
    );

    const metrics$: Observable<SeatPoolMetrics> = allSubscriptionActivity$.pipe(
        filter((activity) => 'pushed' in activity),
        bufferTime(1000),
        withLatestFrom(seatRequests$, subscriptionsWithASeat$, sessionSubscriptions$, assumedMaxSubscriptionCount$, greatestLag$),
        map(([pushes, requests, withASeat, open, count, greatestLag]): SeatPoolMetrics => ({
            seatRequests: requests.length,
            subscriptionsWithASeat: withASeat.size,
            sessionSubscriptions: open.size,
            assumedMaxSubscriptionCount: count,
            pushesPerSecond: pushes.length,
            greatestLag,
        })),
        share()
    );

    const connections = [
        seatRequests$.connect(),
        sessionSubscriptions$.connect(),
        pushRatesOfSubscriptionsWithASeat$.connect(),
        cuts$.connect(),
        limits$.connect(),
        assumedMaxSubscriptionCount$.connect(),
        busiestSubscriptionsMovedOff$.connect(),
        pushesPerSecondAtCuts$.connect(),
        onlyNotCarriedForPushes$.connect(),
        cutRecently$.connect(),
        subscriptionsWithASeat$.connect(),
        allSubscriptionActivity$.connect(),
        lagGrewThisSession$.connect(),
        newestPositions$.connect(),
        warnings$.connect(),
    ];

    return {
        askForSeat$,
        overwhelmed$,
        warnings$: warningsOut$,
        metrics$,
        release: (reason: string) => released.next(reason),
        stop: () => {
            connections.reverse().forEach((connection) => connection.unsubscribe());
            requestChanges.complete();
            refusedForTooManySubscriptions.complete();
        },
    };
}

/**
 * What a transport gives for its subscriptions to reach an endpoint through
 * a pool: the contract every pooled transport fills (a websocket, a wallet),
 * as `GrantedTransport` is for requests on http.
 *
 * @template TChannel The transport's channel: its socket, its wallet.
 * @template TMessage What the channel receives.
 * @template TRawClient The transport's client.
 * @template TSubscription What its raw client subscribes to.
 */
export interface PooledTransport<TChannel, TMessage, TRawClient, TSubscription> {
    /** Creates its raw client for one URI and the tenant machine it is for, every subscription of which goes through `subscribe$`. */
    createRawClient: (channel: TChannel, subscribe$: PooledSubscribe<TSubscription>, tenantMachine: RunningMachine) => TRawClient;
    /**
     * One subscription on the session numbered `sessionNumber` (as the pool channel's `serving$` numbers them): made
     * on that session, it emits `acknowledged` when the endpoint accepts it, then each push, read where it arrives by
     * `decodePush` (`decodedPush`); it errors when the endpoint refuses it; when it ends, it is unmade on that same
     * session, so nothing it sends reaches another one.
     */
    subscriptionOnSession$: <TPush>(
        channel: TChannel,
        sessionNumber: number,
        subscription: TSubscription,
        decodePush: PushDecode<TPush>
    ) => Observable<SubscriptionEvent<TPush>>;
    /** Whether a session closing, as the transport failed, indicates it held too many subscriptions, by what the endpoints send. */
    closeIndicatesTooManySubscriptions: (failure: TransportFailure) => boolean;
    /** Whether a subscribe's refusal says there are too many subscriptions on the session, by what the endpoints send. */
    refusalIndicatesTooManySubscriptions: (refusal: unknown) => boolean;
    /** Whether a session closing, as the transport failed, indicates it was sent too many pushes, by what the endpoints send. */
    closeIndicatesTooManyPushes: (failure: TransportFailure) => boolean;
    /** Whether a message received indicates the channel is sent too many pushes, by what the endpoints send. */
    messageIndicatesTooManyPushes: (message: TMessage) => boolean;
    /** The position a push is about, if it is about one: what its subscription's lag is measured from. */
    pushPosition: (push: unknown) => bigint | undefined;
}

/**
 * A channel's seat pools and its transport's raw clients over them, for the URI the channel is on. Its owner ends it
 * with `stop()`.
 *
 * @template TRawClient The transport's raw client.
 */
export interface PooledRawClients<TRawClient> {
    /** The tenant machine's raw client for the URI the channel is on, each time it moves to one, its subscriptions on the tenant machine's behalf. */
    rawClient$: (tenantMachine: RunningMachine) => Observable<TRawClient>;
    /** Whether the pool of the URI the channel is on says the connection is over the endpoint's limit and unstable. */
    overwhelmed$: Observable<boolean>;
    /** Each second's measurements of the pool of the URI the channel is on. */
    metrics$: Observable<SeatPoolMetrics>;
    /** The `only` subscriptions the endpoint the channel is on will not carry, as they change. */
    warnings$: Observable<SeatWarning>;
    /** Tells every asker of the URI's pool it is done with, and why, and forgets its raw clients. */
    release: (uri: string, reason: string) => void;
    /** Stops every pool. */
    stop: () => void;
}

/**
 * A channel's seat pools, one per URI it connects to, and its transport's
 * raw clients over them: one raw client per URI and machine, every
 * subscription of which asks that URI's pool for a seat on that machine's
 * behalf. It is the only way to the pools, so every subscription on the
 * channel has a seat, whatever the transport. The pooled counterpart of
 * `grantedRawClients`.
 *
 * @param channel The transport's channel, which its raw clients and subscriptions use.
 * @param poolChannel The channel's URI, sessions, closes and messages.
 * @param transport The transport's raw client, its one subscription on one session, and what too many looks like to it.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param chainPosition$ The chain's current position, from its clock (spec 9.6), which each subscription's lag is
 *   measured against. Until the clocks exist it is `NEVER`, and every lag is unknown.
 * @returns The pools' raw clients. Their owner ends them with `stop()`.
 */
export function pooledRawClients<TChannel, TMessage, TRawClient, TSubscription>(
    channel: TChannel,
    poolChannel: PoolChannel<TMessage>,
    transport: PooledTransport<TChannel, TMessage, TRawClient, TSubscription>,
    networkConnectionProbe: ConnectionProbeMachine,
    chainPosition$: Observable<bigint> = NEVER
): PooledRawClients<TRawClient> {
    const transportFailures$ = poolChannel.closes$.pipe(
        map(closeTransportFailure),
        filter((failure) => failure !== undefined)
    );
    const evidenceOfTooManySubscriptions$ = transportFailures$.pipe(filter(transport.closeIndicatesTooManySubscriptions));
    const evidenceOfTooManyPushes$ = merge(
        transportFailures$.pipe(filter(transport.closeIndicatesTooManyPushes)),
        poolChannel.received$.pipe(filter(({ message }) => transport.messageIndicatesTooManyPushes(message)))
    );
    const poolsByUri = new Map<string, SeatPool<TSubscription>>();
    const poolForUri = (uri: string): SeatPool<TSubscription> => {
        const made = poolsByUri.get(uri);
        if (made !== undefined) return made;
        const pool = seatPool(
            poolChannel,
            uri,
            networkConnectionProbe,
            evidenceOfTooManySubscriptions$,
            evidenceOfTooManyPushes$,
            <TPush>(sessionNumber: number, subscription: TSubscription, decodePush: PushDecode<TPush>) =>
                transport.subscriptionOnSession$(channel, sessionNumber, subscription, decodePush),
            transport.refusalIndicatesTooManySubscriptions,
            transport.pushPosition,
            chainPosition$
        );
        poolsByUri.set(uri, pool);
        return pool;
    };
    // One raw client per URI and tenant machine, created the first time it is asked for and kept.
    const rawClients = new Map<string, WeakMap<RunningMachine, TRawClient>>();
    const rawClient$ = (tenantMachine: RunningMachine): Observable<TRawClient> =>
        poolChannel.uri$.pipe(
            map((uri) => {
                const byTenantMachine = rawClients.get(uri) ?? new WeakMap<RunningMachine, TRawClient>();
                rawClients.set(uri, byTenantMachine);
                const made = byTenantMachine.get(tenantMachine);
                if (made !== undefined) return made;
                const rawClient = transport.createRawClient(
                    channel,
                    (subscription, decodePush, priority) => poolForUri(uri).askForSeat$(subscription, decodePush, priority, tenantMachine),
                    tenantMachine
                );
                byTenantMachine.set(tenantMachine, rawClient);
                return rawClient;
            })
        );
    return {
        rawClient$,
        overwhelmed$: poolChannel.uri$.pipe(switchMap((uri) => poolForUri(uri).overwhelmed$)),
        metrics$: poolChannel.uri$.pipe(switchMap((uri) => poolForUri(uri).metrics$)),
        warnings$: poolChannel.uri$.pipe(switchMap((uri) => poolForUri(uri).warnings$)),
        release: (uri: string, reason: string) => {
            const pool = poolsByUri.get(uri);
            poolsByUri.delete(uri);
            rawClients.delete(uri);
            pool?.release(reason);
            pool?.stop();
        },
        stop: () => {
            for (const pool of poolsByUri.values()) pool.stop();
            poolsByUri.clear();
        },
    };
}

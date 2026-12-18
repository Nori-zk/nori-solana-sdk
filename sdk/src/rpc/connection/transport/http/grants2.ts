import { type RunningMachine } from '@yaw-rx/ystate';
import {
    BehaviorSubject,
    catchError,
    defer,
    distinctUntilChanged,
    EMPTY,
    filter,
    finalize,
    interval,
    map,
    type Observable,
    of,
    share,
    Subject,
    Subscription,
    switchMap,
    take,
    throwError,
    timeout,
    timer,
} from 'rxjs';
import { messageOf } from '../../../../utils/messageOf.js';
import { type TransportFailure } from '../../probe/check2.js';

/** The HTTP status an endpoint turns a request away with when it gets too many. */
export const TOO_MANY_REQUESTS = 429;

/** What went to an endpoint through its connection in one second, and the rate after it. */
export interface ConnectionLoad {
    /** The requests each tenant machine sent, by tenant machine. */
    perTenantMachine: Map<RunningMachine, number>;
    /** The requests all tenant machines sent, those turned away included. */
    total: number;
    /** The requests the endpoint turned away for too many requests. */
    tooMany: number;
    /** The requests still waiting for their turn at the end of the second. */
    queued: number;
    /** The rate the grants let requests through after this second; `Infinity` while unlimited. */
    ratePerSecond: number;
}

/** How many seconds in a row with nothing waiting and nothing turned away lift a limit. */
export const QUIET_SECONDS_TO_LIFT = 30;

/**
 * A request that was never sent to its endpoint: its connection left the
 * endpoint, or stopped, while it waited for its turn. It never reached the
 * node, so the runner tells the connection and the read waits for it.
 */
export class RequestNotSentError extends Error {
    constructor(reason: string) {
        super(`The request was never sent: ${reason}`);
        this.name = 'RequestNotSentError';
    }
}

/**
 * How long an endpoint asked to be left alone, from a `Retry-After` value:
 * delay seconds or an HTTP date.
 *
 * @param value The header's value, if there is one.
 * @returns The wait in ms, or `undefined` when it gave none.
 */
export function parseRetryAfterMs(value: string | null | undefined): number | undefined {
    if (value === null || value === undefined || value.trim() === '') return undefined;
    if (/^\d+$/.test(value.trim())) return Number(value.trim()) * 1000;
    const at = Date.parse(value);
    return Number.isNaN(at) ? undefined : Math.max(0, at - Date.now());
}

/** A request the endpoint answered. */
export interface RequestAnswered<TAnswer> {
    answered: TAnswer;
}

/** A request that failed: a transport failure, a timeout, or an error answer the transport raises. */
export interface RequestFailed {
    failed: unknown;
}

/** How one request came back, as its transport tells it. */
export type RequestResult<TAnswer> = RequestAnswered<TAnswer> | RequestFailed;

/**
 * One request sent to the endpoint, and how it came back, as it came back.
 *
 * @template TAnswer What the transport's requests answer with.
 */
export interface RequestOutcome<TAnswer> {
    /** When it came back. */
    at: number;
    /** The machine whose turn it took. */
    tenantMachine: RunningMachine;
    /** How it came back. */
    outcome: RequestResult<TAnswer>;
}

/** One request waiting for its tenant machine's turn. */
interface Waiting {
    tenantMachine: RunningMachine;
    granted: Subject<void>;
}

/** One request sent in the second being counted, and whether the endpoint turned it away for too many. */
interface SentThisSecond {
    tenantMachine: RunningMachine;
    tooMany: boolean;
}

/**
 * One endpoint's grants, its requests answering with `TAnswer`. Its owner ends them with `stop()`.
 *
 * @template TAnswer What the transport's requests answer with.
 */
interface ConnectionGrants<TAnswer> {
    /**
     * The request, sent on the tenant machine's turn and again each time `turnedAway` says the endpoint turned it away,
     * after any wait it asked for; its answer, or its failure. With `key`, an identical request waiting or in flight
     * is joined, on the turns of the tenant machine that asked first.
     */
    send$: <T extends TAnswer>(
        tenantMachine: RunningMachine,
        request: () => Observable<T>,
        turnedAway: (outcome: RequestResult<TAnswer>) => boolean,
        retryAfterMs?: (outcome: RequestResult<TAnswer>) => number | undefined,
        key?: string
    ) => Observable<T>;
    /** Each second's count, and the rate after it. */
    load$: Observable<ConnectionLoad>;
    /** The limit, as it changes; `Infinity` while unlimited. */
    ratePerSecond$: Observable<number>;
    /** How each request sent came back, as it comes back: answered, or failed. */
    requestOutcome$: Observable<RequestOutcome<TAnswer>>;
    /** Fails every request still waiting (`RequestNotSentError`). */
    release: (reason: string) => void;
    /** Stops granting, and releases every request still waiting. */
    stop: () => void;
}

/**
 * An http connection's grants: every request to its endpoint takes one,
 * whichever running machine sends it (its tenant machine) and whatever the
 * request is for (a first read, a refresh, a retry, a poll, a send).
 *
 * The grants work out the rate the endpoint takes from what it answers,
 * counting each second what went and what it turned away for too many
 * requests (which the transport tells, from the endpoint's HTTP status):
 *
 * - Unlimited, a request goes at once.
 * - A second with requests turned away limits the rate: to what got through
 *   that second, or, already limited, to half the limit.
 * - A limited second with requests still waiting and none turned away raises
 *   the limit by one; `quietSecondsToLift` seconds in a row with none waiting
 *   and none turned away lift it.
 * - A request turned away with a `Retry-After` pauses every grant until it
 *   has passed.
 *
 * Limited, the requests go `ratePerSecond$` a second, one from each waiting
 * tenant machine in turn (round robin). A request turned away waits for its
 * tenant machine's next turn and is sent again, so its sender never sees it;
 * unlimited, those wait for the next second rather than going again at
 * once. Each second's count (`load$`) is what the connection's machine
 * reads.
 *
 * @template TAnswer What the transport's requests answer with.
 * @param quietSecondsToLift How many seconds in a row with nothing waiting and nothing turned away lift a limit.
 * @returns The grants. Their owner ends them with `stop()`.
 */
function connectionGrants<TAnswer>(quietSecondsToLift: number): ConnectionGrants<TAnswer> {
    // Each tenant machine's waiting requests, oldest first; the map's order is the round robin's.
    const queues = new Map<RunningMachine, Waiting[]>();
    const rate$ = new BehaviorSubject(Infinity);
    let lastServed: RunningMachine | undefined;
    let second: SentThisSecond[] = [];
    // Until when the endpoint asked for nothing more (its `Retry-After`), and whether the grants stopped.
    let pausedUntil = 0;
    let stopped = false;
    const resuming = new Subscription();
    const paused = () => Date.now() < pausedUntil;
    // Every request sent, and how it came back, as it came back: turned away ones included, as the endpoint answered.
    const outcomes = new Subject<RequestOutcome<TAnswer>>();

    const enqueue = (waiting: Waiting, atFront: boolean) => {
        const queue = queues.get(waiting.tenantMachine) ?? [];
        queues.set(waiting.tenantMachine, atFront ? [waiting, ...queue] : [...queue, waiting]);
    };
    const remove = (waiting: Waiting) => {
        const queue = queues.get(waiting.tenantMachine)?.filter((other) => other !== waiting) ?? [];
        if (queue.length === 0) queues.delete(waiting.tenantMachine);
        else queues.set(waiting.tenantMachine, queue);
    };
    const queued = () => [...queues.values()].reduce((count, queue) => count + queue.length, 0);
    /** Grants the next tenant machine after the one served last its oldest waiting request. */
    const grantNext = () => {
        const tenantMachines = [...queues.keys()];
        if (tenantMachines.length === 0 || paused()) return;
        const tenantMachine = tenantMachines[(lastServed === undefined ? 0 : tenantMachines.indexOf(lastServed) + 1) % tenantMachines.length];
        lastServed = tenantMachine;
        const [waiting] = queues.get(tenantMachine) ?? [];
        if (waiting === undefined) return;
        remove(waiting);
        waiting.granted.next();
    };

    // Seconds in a row, while limited, with nothing waiting and nothing turned away.
    let quietSeconds = 0;
    /**
     * The limit after a second: set by requests turned away, raised by one
     * each second requests wait and none is turned away, and lifted only once
     * `QUIET_SECONDS_TO_LIFT` seconds in a row have had nothing waiting and
     * nothing turned away, so a burst after a lull is paced at the rate
     * learned rather than turned away again.
     */
    const nextRate = (rate: number, sent: number, tooMany: number, waiting: number): number => {
        if (tooMany > 0) {
            quietSeconds = 0;
            return rate === Infinity ? Math.max(1, sent - tooMany) : Math.max(1, Math.floor(rate / 2));
        }
        if (rate === Infinity) return rate;
        if (waiting > 0) {
            quietSeconds = 0;
            return rate + 1;
        }
        quietSeconds++;
        return quietSeconds >= quietSecondsToLift ? Infinity : rate;
    };

    // Each second: count what went, work out the rate, and, unlimited, send again those turned away.
    const load$: Observable<ConnectionLoad> = interval(1000).pipe(
        map((): ConnectionLoad => {
            const counted = second;
            second = [];
            const tooMany = counted.filter((sent) => sent.tooMany).length;
            const waiting = queued();
            rate$.next(nextRate(rate$.value, counted.length, tooMany, waiting));
            if (rate$.value === Infinity) for (let turn = 0; turn < waiting; turn++) grantNext();
            return {
                perTenantMachine: counted.reduce(
                    (counts, { tenantMachine }) => counts.set(tenantMachine, (counts.get(tenantMachine) ?? 0) + 1),
                    new Map<RunningMachine, number>()
                ),
                total: counted.length,
                tooMany,
                queued: waiting,
                ratePerSecond: rate$.value,
            };
        }),
        share()
    );
    const counting: Subscription = load$.subscribe();

    // Limited, one request each tick of the rate.
    const granting: Subscription = rate$
        .pipe(
            distinctUntilChanged(),
            switchMap((rate) => (rate === Infinity ? EMPTY : interval(1000 / rate)))
        )
        .subscribe(() => grantNext());

    /**
     * The tenant machine's turn: at once while unlimited and not paused for a
     * request not turned away before, else when it comes; never once the
     * grants have stopped.
     */
    const turn$ = (tenantMachine: RunningMachine, turnedAwayBefore: boolean): Observable<void> =>
        defer(() => {
            if (stopped) return throwError(() => new RequestNotSentError('its connection stopped.'));
            if (rate$.value === Infinity && !turnedAwayBefore && !paused()) return of(undefined);
            const waiting: Waiting = { tenantMachine, granted: new Subject<void>() };
            enqueue(waiting, turnedAwayBefore);
            return waiting.granted.pipe(
                take(1),
                finalize(() => remove(waiting))
            );
        });

    /**
     * Grants nothing until `waitMs` from now, as the endpoint asked; then,
     * unlimited, every waiting request goes, and limited, the ticks go on.
     */
    const pauseFor = (waitMs: number) => {
        const until = Date.now() + waitMs;
        if (until <= pausedUntil) return;
        pausedUntil = until;
        resuming.add(
            timer(waitMs).subscribe(() => {
                if (rate$.value !== Infinity) return;
                for (let turn = queued(); turn > 0; turn--) grantNext();
            })
        );
    };

    // Requests waiting or in flight, by what they ask: an identical one joins rather than takes its own turn.
    const sharedByKey = new Map<string, Observable<TAnswer>>();

    const sendOnce$ = <T extends TAnswer>(
        tenantMachine: RunningMachine,
        request: () => Observable<T>,
        turnedAway: (outcome: RequestResult<TAnswer>) => boolean,
        retryAfterMs: (outcome: RequestResult<TAnswer>) => number | undefined
    ): Observable<T> => {
        const attempt = (turnedAwayBefore: boolean): Observable<T> =>
            turn$(tenantMachine, turnedAwayBefore).pipe(
                switchMap(() =>
                    request().pipe(
                        map((answered): RequestResult<T> => ({ answered })),
                        catchError((failed: unknown) => of({ failed }))
                    )
                ),
                switchMap((outcome) => {
                    outcomes.next({ at: Date.now(), tenantMachine, outcome });
                    const tooMany = turnedAway(outcome);
                    second.push({ tenantMachine, tooMany });
                    if (!tooMany) return 'answered' in outcome ? of(outcome.answered) : throwError(() => outcome.failed);
                    const waitMs = retryAfterMs(outcome);
                    if (waitMs !== undefined && waitMs > 0) pauseFor(waitMs);
                    return attempt(true);
                })
            );
        return attempt(false);
    };

    /**
     * The request, coalesced by `key` when given: while one asking the same
     * waits or is in flight, the same answer is shared, on the turns of the
     * tenant machine that asked first.
     */
    const send$ = <T extends TAnswer>(
        tenantMachine: RunningMachine,
        request: () => Observable<T>,
        turnedAway: (outcome: RequestResult<TAnswer>) => boolean,
        retryAfterMs: (outcome: RequestResult<TAnswer>) => number | undefined = () => undefined,
        key?: string
    ): Observable<T> => {
        if (key === undefined) return sendOnce$(tenantMachine, request, turnedAway, retryAfterMs);
        // The same key asks the same, so its answer is the one this caller asks for; the types cannot see that
        // two callers asking the same expect the same answer.
        const joined = sharedByKey.get(key) as Observable<T> | undefined;
        if (joined !== undefined) return joined;
        const shared = sendOnce$(tenantMachine, request, turnedAway, retryAfterMs).pipe(
            finalize(() => {
                if (sharedByKey.get(key) === shared) sharedByKey.delete(key);
            }),
            share()
        );
        sharedByKey.set(key, shared);
        return shared;
    };

    /** Fails every request still waiting for its turn: it is never sent, and fails rather than hang. */
    const release = (reason: string) => {
        for (const queue of [...queues.values()])
            for (const waiting of queue) waiting.granted.error(new RequestNotSentError(reason));
    };

    return {
        send$,
        load$,
        ratePerSecond$: rate$.pipe(distinctUntilChanged()),
        requestOutcome$: outcomes.asObservable(),
        release,
        stop: () => {
            stopped = true;
            counting.unsubscribe();
            granting.unsubscribe();
            resuming.unsubscribe();
            rate$.complete();
            release('its connection stopped.');
            outcomes.complete();
        },
    };
}

/**
 * A request sent through the grants, on the turn of the tenant machine its
 * raw client was made for. With `key` (what it asks: its method and params), an
 * identical request already waiting or in flight at the endpoint is joined
 * rather than sent again. Each request answers with what the transport's
 * requests answer with, or a narrower type its caller names.
 *
 * @template TAnswer What the transport's requests answer with.
 */
export type GrantedSend<TAnswer> = <T extends TAnswer>(request: () => Observable<T>, key?: string) => Observable<T>;

/**
 * What a transport gives for its requests to reach an endpoint: the
 * contract every transport behind a connection fills.
 *
 * @template TRawClient Its raw client.
 * @template TAnswer What its requests answer with.
 */
export interface GrantedTransport<TRawClient, TAnswer> {
    /** Creates its raw client for one URI and the tenant machine it is for, every request of which goes through `send$`. */
    createRawClient: (uri: string, send$: GrantedSend<TAnswer>, tenantMachine: RunningMachine) => TRawClient;
    /** Whether the endpoint turned a request away for too many requests, from how it came back. */
    turnedAway: (outcome: RequestResult<TAnswer>) => boolean;
    /** How long the endpoint asked to be left alone when it turned a request away (its `Retry-After`), if it said. */
    retryAfterMs?: (outcome: RequestResult<TAnswer>) => number | undefined;
    /**
     * Whether a request reached the endpoint, from how it came back: any
     * answer did, an error answer included, and only a request that got none
     * (a transport failure, a timeout) did not (default: whether it was
     * answered at all).
     */
    reachedEndpoint?: (outcome: RequestResult<TAnswer>) => boolean;
}

/**
 * What the requests at one URI say of its endpoint, as they come back, for its probe.
 *
 * @template TAnswer What the transport's requests answer with.
 */
export interface ConnectionEvidence<TAnswer> {
    /** Each request that reached the endpoint. */
    received$: Observable<RequestOutcome<TAnswer>>;
    /** Each request that did not. */
    transportFailures$: Observable<TransportFailure>;
}

/**
 * How one raw client's requests are sent. With `timeoutMs`, each request fails once sent and unanswered for that long
 * (the wait for its turn is not counted). With `joinsIdenticalRequests` false, each of its requests is sent on its own
 * and never joins, nor is joined by, an identical one: a probe's test query, whose answer must answer that query.
 */
export interface RawClientSettings {
    /** How long a request may go unanswered once sent (default: no limit). */
    timeoutMs?: number;
    /** Whether its requests join identical ones waiting or in flight (default: true). */
    joinsIdenticalRequests?: boolean;
}

/**
 * A connection's grants and its transport's raw clients over them, for the URI the connection is at. Its owner ends
 * them with `stop()`.
 *
 * @template TRawClient The transport's raw client.
 * @template TAnswer What the transport's requests answer with.
 */
export interface GrantedRawClients<TRawClient, TAnswer> {
    /** The tenant machine's raw client for the URI the connection is at, each time it moves to one, its requests on the tenant machine's turns. */
    rawClient$: (tenantMachine: RunningMachine, settings?: RawClientSettings) => Observable<TRawClient>;
    /** Each second's count at the URI the connection is at, and the rate after it. */
    load$: Observable<ConnectionLoad>;
    /** The limit at the URI the connection is at, as it changes; `Infinity` while unlimited. */
    rate$: Observable<number>;
    /** What the requests at the URI say of the endpoint, as they come back, for its probe. */
    reachabilityEvidence: (uri: string) => ConnectionEvidence<TAnswer>;
    /** Fails every request still waiting at the URI, never sent. */
    release: (uri: string, reason: string) => void;
    /** Stops granting at every URI, and releases what still waits. */
    stop: () => void;
}

/**
 * A connection's grants, one per endpoint (URI), and its transport's raw
 * clients over them: one raw client per URI and tenant machine, every request
 * of which takes that tenant machine's turn at that URI. It is the only way to
 * the grants, so every request to an endpoint takes one, whatever the
 * transport. Each URI learns its own rate.
 *
 * @param transport The transport's raw client, and what too many requests look like to it.
 * @param uri$ The URI the connection is at, as it changes.
 * @param quietSecondsToLift How many seconds in a row with nothing waiting and nothing turned away lift a limit.
 * @returns The grants' raw clients. Their owner ends them with `stop()`.
 */
export function grantedRawClients<TRawClient, TAnswer>(
    transport: GrantedTransport<TRawClient, TAnswer>,
    uri$: Observable<string>,
    quietSecondsToLift: number = QUIET_SECONDS_TO_LIFT
): GrantedRawClients<TRawClient, TAnswer> {
    const grantsByUri = new Map<string, ConnectionGrants<TAnswer>>();
    let stopped = false;
    const uriGrants = (uri: string): ConnectionGrants<TAnswer> => {
        const made = grantsByUri.get(uri);
        if (made !== undefined) return made;
        const grants = connectionGrants<TAnswer>(quietSecondsToLift);
        grantsByUri.set(uri, grants);
        // Once stopped, an endpoint asked for afterwards sends nothing either.
        if (stopped) grants.stop();
        return grants;
    };
    // One raw client per URI, settings and tenant machine, created the first time it is asked for and kept.
    const rawClients = new Map<string, WeakMap<RunningMachine, TRawClient>>();
    const rawClient$ = (tenantMachine: RunningMachine, settings: RawClientSettings = {}): Observable<TRawClient> =>
        uri$.pipe(
            map((uri) => {
                const { timeoutMs, joinsIdenticalRequests = true } = settings;
                const rawClientKey = `${uri} ${timeoutMs ?? ''} ${joinsIdenticalRequests}`;
                const byTenantMachine = rawClients.get(rawClientKey) ?? new WeakMap<RunningMachine, TRawClient>();
                rawClients.set(rawClientKey, byTenantMachine);
                const made = byTenantMachine.get(tenantMachine);
                if (made !== undefined) return made;
                const grants = uriGrants(uri);
                // A raw client with its own timeout shares only with raw clients with the same one; one that joins no
                // identical request sends each of its own.
                const send$: GrantedSend<TAnswer> = (request, key) =>
                    grants.send$(
                        tenantMachine,
                        timeoutMs === undefined ? request : () => request().pipe(timeout(timeoutMs)),
                        transport.turnedAway,
                        transport.retryAfterMs,
                        key === undefined || !joinsIdenticalRequests ? undefined : `${timeoutMs ?? ''} ${key}`
                    );
                const rawClient = transport.createRawClient(uri, send$, tenantMachine);
                byTenantMachine.set(tenantMachine, rawClient);
                return rawClient;
            })
        );
    const reachedEndpoint = transport.reachedEndpoint ?? ((outcome: RequestResult<TAnswer>) => 'answered' in outcome);
    const reachabilityEvidence = (uri: string): ConnectionEvidence<TAnswer> => {
        const outcome$ = uriGrants(uri).requestOutcome$;
        return {
            received$: outcome$.pipe(filter(({ outcome }) => reachedEndpoint(outcome))),
            transportFailures$: outcome$.pipe(
                filter(({ outcome }) => !reachedEndpoint(outcome)),
                map(({ outcome }): TransportFailure => ({
                    reason: `A request to ${uri} got no answer: ${'failed' in outcome ? messageOf(outcome.failed) : 'no reason given'}`,
                }))
            ),
        };
    };
    return {
        rawClient$,
        load$: uri$.pipe(switchMap((uri) => uriGrants(uri).load$)),
        rate$: uri$.pipe(switchMap((uri) => uriGrants(uri).ratePerSecond$)),
        reachabilityEvidence,
        release: (uri: string, reason: string) => grantsByUri.get(uri)?.release(reason),
        stop: () => {
            stopped = true;
            for (const grants of grantsByUri.values()) grants.stop();
        },
    };
}

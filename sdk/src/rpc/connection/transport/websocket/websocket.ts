import {
    buffer,
    catchError,
    concat,
    connectable,
    defer,
    distinctUntilChanged,
    EMPTY,
    filter,
    finalize,
    from,
    ignoreElements,
    map,
    merge,
    mergeMap,
    Observable,
    type Observer,
    of,
    pairwise,
    race,
    ReplaySubject,
    scan,
    share,
    shareReplay,
    startWith,
    Subject,
    type Subscription,
    switchMap,
    take,
    takeUntil,
    throwError,
    withLatestFrom,
} from 'rxjs';
import {
    webSocket,
    type WebSocketSubjectConfig,
} from 'rxjs/webSocket';
import { type GraphState } from '../../../../utils/machines.js';
import { type ChannelClose, type ConnectionChannel, type ReceivedMessage, type SentMessage } from './channel.js';
import { SERVING_NODES } from '../../connection.js';
import { type TransportFailure, transportFailureOfClose } from '../../probe/check.js';
import { type HealthCheckTimings } from '../../healthCheckTimings.js';

/**
 * An RPC node's heartbeat: the socket's test query. `ping` is sent when a
 * check of the connection has seen nothing come in for `intervalMs`, and its
 * reply passes the check.
 */
export interface WebSocketHeartbeat<T> {
    /** The message sent as the test query. */
    ping: T;
    /** Whether a received message is the reply to `ping`; replies are not passed on to the socket's subscribers. */
    isPong: (message: T) => boolean;
    /** How long a check waits for something to come in before it sends `ping`, in ms. */
    intervalMs: number;
    /** How long `ping` may take to be answered, in ms (default: `healthCheckTimeoutMs`). */
    timeoutMs?: number;
}

/**
 * Extension of WebSocketSubjectConfig with the connection machine's
 * settings: the heartbeat, the attempts allowed and the timings
 * (`healthCheckTimeoutMs` bounds opening and the check;
 * `healthCheckIntervalMs` paces an RPC node's heartbeat).
 */
export interface ReconnectingWebSocketConfig<T>
    extends WebSocketSubjectConfig<T>,
        Pick<HealthCheckTimings, 'retryBackoff' | 'healthCheckTimeoutMs' | 'healthCheckIntervalMs' | 'quietSecondsToLift'> {
    /** The socket's test query, for its probe. */
    heartbeat?: WebSocketHeartbeat<T>;
    /** How many attempts may fail in a row before giving up (default: no limit). */
    maxFailedAttempts?: number;
    /**
     * The endpoint's addresses, in order: each attempt to connect goes to the
     * one its failed attempts in a row pick, so a failed attempt moves on to
     * the next and the list wraps round (default: `url` alone).
     */
    urls?: readonly string[];
}

/**
 * The address an attempt to connect goes to: the one a serving node is on,
 * or the one the failed attempts in a row pick, in turn through the list.
 *
 * @param state A state of the connection machine.
 * @param urls The endpoint's addresses.
 * @returns The address.
 */
const urlOfAttempt = ({ data }: GraphState, urls: readonly string[]): string => {
    const { url, failedChecks } = data as { url?: unknown; failedChecks?: unknown };
    if (typeof url === 'string') return url;
    return urls[(typeof failedChecks === 'number' ? failedChecks : 0) % urls.length];
};

/** The nodes the socket is held in: while it is checked, and while it serves. */
const HOLDING_NODES: readonly string[] = ['connecting', ...SERVING_NODES];

/** A message to send, and the number of the socket it is for, if it is for one socket only. */
type Outgoing<T> = { message: T; socket: number | undefined };

/** One socket the connection holds: its number, and what happens on it while it is held. */
interface HeldSocket<T> {
    /** Its number: one more than the socket the connection held before it. */
    number: number;
    /** The URL it connects to. */
    url: string;
    /** Once, when it opens. */
    opened$: Observable<void>;
    /** Once, when it closes, with the close event. */
    closed$: Observable<CloseEvent>;
    /** Every message it receives, until it closes. */
    received$: Observable<T>;
    /** Every message sent on it, with when it was sent. */
    sent$: Observable<SentMessage<T>>;
}

/**
 * One socket to `url`, opened when subscribed and closed when unsubscribed.
 * Its subscription holds it: it receives, and every outgoing message for it
 * (one for no socket in particular, or for its number) goes into it. rxjs's
 * `WebSocketSubject` reports opening and closing through observers, which
 * are bridged to `opened$` and `closed$`.
 *
 * @param url The URL.
 * @param config The socket's configuration.
 * @param number The socket's number.
 * @param outgoing$ Every message to send, and the socket each is for.
 * @returns The held socket, once; its subscription holds the socket.
 */
function heldSocket$<T>(
    url: string,
    config: WebSocketSubjectConfig<T>,
    number: number,
    outgoing$: Observable<Outgoing<T>>
): Observable<HeldSocket<T>> {
    return new Observable<HeldSocket<T>>((subscriber) => {
        const opened = new ReplaySubject<void>(1);
        const closed = new ReplaySubject<CloseEvent>(1);
        const socket = webSocket<T>({
            ...config,
            url,
            openObserver: {
                next: (event) => {
                    opened.next();
                    config.openObserver?.next?.(event);
                },
            },
            closeObserver: {
                next: (event) => {
                    closed.next(event);
                    config.closeObserver?.next?.(event);
                },
            },
        });
        // A socket's error arrives with its close, which `closed$` reports: the messages end there. Shared once,
        // so a subscriber arriving after the close gets the end, never a new connection from `WebSocketSubject`.
        const received$ = socket.pipe(
            catchError(() => closed.pipe(take(1), ignoreElements())),
            share({ resetOnError: false, resetOnComplete: false })
        );
        const forThisSocket$ = outgoing$.pipe(
            filter(({ socket: forSocket }) => forSocket === undefined || forSocket === number),
            map(({ message }) => message)
        );
        // What is handed over before the socket opens waits for it; each message is recorded as it goes, until it closes.
        const sent$ = concat(
            forThisSocket$.pipe(
                buffer(opened),
                take(1),
                mergeMap((waiting: T[]) => from(waiting))
            ),
            forThisSocket$
        ).pipe(
            takeUntil(closed),
            map((message) => ({ at: Date.now(), message })),
            share()
        );
        const holding = received$.subscribe();
        holding.add(sent$.pipe(map(({ message }) => message)).subscribe(socket));
        subscriber.next({
            number,
            url,
            opened$: opened.pipe(take(1)),
            closed$: closed.pipe(take(1)),
            received$,
            sent$,
        });
        return () => holding.unsubscribe();
    });
}

/**
 * How a socket's close event is observed: the endpoint's close, with its
 * code and reason, when the closing handshake completed (`wasClean`), and the
 * socket being lost otherwise.
 *
 * @param event The close event.
 * @returns The channel's close.
 */
const channelCloseOf = (event: CloseEvent): ChannelClose =>
    event.wasClean
        ? { closed: 'byEndpoint', at: Date.now(), code: event.code, reason: event.reason }
        : { closed: 'lostWithoutCloseFrame', at: Date.now() };

/**
 * A websocket whose socket follows its connection machine
 * (`WebSocketConnectionGraph`): a new socket when the machine enters a node
 * that holds one (`connecting`, `ready`, `overwhelmed`) from one that does
 * not, kept while it holds one, and closed in every other node. Like rxjs's
 * `WebSocketSubject`, `next` sends, subscribing receives, `complete` closes
 * and `multiplex` runs one stream on the shared socket.
 *
 * - `channel`: everything sent and received on its sockets, and how each
 *   one closed, our own closes included.
 * - `transportFailures$`: each socket the endpoint closed or that was lost.
 * - `serving$`: each socket's number, each time the machine comes to serve over it.
 * - `nextOn(socket, message)` sends only while that socket is the held one.
 * - Its subscribers get every message received but the heartbeat's replies.
 *
 * @template T Type of message payload sent/received over the socket.
 */
export class ReconnectingWebSocketSubject<T> extends Subject<T> {
    /** The owner asks to connect again after giving up. */
    readonly retry$ = new Subject<void>();
    /** The owner is closing the connection. */
    readonly close$ = new Subject<void>();
    /** The URL the socket connects to, as it changes: the first of the endpoint's addresses, then each attempt's. */
    readonly url$: Observable<string>;
    /** Each socket's number, each time the machine comes to serve over it: a new socket, or the same one after a recheck. */
    readonly serving$: Observable<number>;
    /** Everything that went through the sockets, in both directions, and how each one closed. */
    readonly channel: ConnectionChannel<T, T>;
    /** Each socket the endpoint closed or that was lost. */
    readonly transportFailures$: Observable<TransportFailure>;
    /** A reconnect asked for with `forceReconnect()`. */
    readonly reconnectRequested$: Observable<{ error: string; url: string }>;
    /** The held socket ending, for a connection that follows its socket alone: a transport failure, or a reconnect asked for. */
    readonly dropped$: Observable<{ error: string; url: string }>;
    private readonly held$: Observable<HeldSocket<T> | undefined>;
    private readonly outgoing = new Subject<Outgoing<T>>();
    private readonly reconnect = new Subject<void>();
    private readonly failed = new Subject<never>();
    private readonly messages$: Observable<T>;
    private readonly holding: Subscription;

    /**
     * @param config The socket's configuration, the heartbeat and the timings.
     * @param connection$ The connection machine's states, from `currentNode$`.
     */
    constructor(config: ReconnectingWebSocketConfig<T>, connection$: Observable<GraphState>) {
        super();
        const urls = config.urls ?? [config.url];

        // A socket per stretch of nodes that hold one, at the URL of the attempt that starts it, numbered in turn.
        const held = connectable(
            connection$.pipe(
                map((state) => ({ holds: HOLDING_NODES.includes(state.node), url: urlOfAttempt(state, urls) })),
                distinctUntilChanged((previous, next) => previous.holds === next.holds),
                scan<{ holds: boolean; url: string }, { holds: boolean; url: string; number: number }>(
                    (last, { holds, url }) => ({ holds, url, number: holds ? last.number + 1 : last.number }),
                    { holds: false, url: urls[0], number: 0 }
                ),
                switchMap(
                    ({ holds, url, number }): Observable<HeldSocket<T> | undefined> =>
                        holds ? heldSocket$(url, config, number, this.outgoing) : of(undefined)
                )
            ),
            { connector: () => new ReplaySubject<HeldSocket<T> | undefined>(1), resetOnDisconnect: false }
        );
        this.held$ = held;
        this.url$ = held.pipe(
            filter((socket): socket is HeldSocket<T> => socket !== undefined),
            map((socket) => socket.url),
            startWith(urls[0]),
            distinctUntilChanged(),
            shareReplay({ bufferSize: 1, refCount: false })
        );

        const sent$: Observable<SentMessage<T>> = this.held$.pipe(
            switchMap((socket) => socket?.sent$ ?? EMPTY),
            share()
        );
        const received$: Observable<ReceivedMessage<T>> = this.held$.pipe(
            switchMap((socket) => socket?.received$ ?? EMPTY),
            map((message) => ({ at: Date.now(), message })),
            share()
        );
        // Each socket's close as it was observed, and our own close of a socket that had not closed.
        const closes$: Observable<ChannelClose> = this.held$.pipe(
            startWith(undefined),
            pairwise(),
            switchMap(([left, socket]) =>
                merge(
                    left === undefined
                        ? EMPTY
                        : of<ChannelClose>({ closed: 'byUs', at: Date.now() }).pipe(takeUntil(left.closed$)),
                    socket?.closed$.pipe(map(channelCloseOf)) ?? EMPTY
                )
            ),
            share()
        );
        this.channel = { sent$, received$, closes$ };

        this.transportFailures$ = closes$.pipe(
            map(transportFailureOfClose),
            filter((failure): failure is TransportFailure => failure !== undefined)
        );
        this.reconnectRequested$ = this.reconnect.pipe(
            withLatestFrom(this.url$),
            map(([, url]) => ({ error: `Reconnect requested for ${url}.`, url }))
        );
        this.dropped$ = merge(
            this.transportFailures$.pipe(
                withLatestFrom(this.url$),
                map(([{ reason, code }, url]) => ({
                    error: `The websocket to ${url} closed (${code ?? 'no code'}${reason ? `: ${reason}` : ''}).`,
                    url,
                }))
            ),
            this.reconnectRequested$
        );

        this.messages$ = merge(
            received$.pipe(
                map(({ message }) => message),
                filter((message) => !(config.heartbeat?.isPong(message) ?? false))
            ),
            this.failed
        ).pipe(share());

        // The number of the socket that is open now, if one is.
        const openSocketNumber$ = this.held$.pipe(
            switchMap(
                (socket): Observable<number | undefined> =>
                    socket === undefined
                        ? of(undefined)
                        : merge(
                              socket.opened$.pipe(map((): number | undefined => socket.number)),
                              socket.closed$.pipe(map((): number | undefined => undefined))
                          )
            ),
            startWith(undefined)
        );
        // Each time the connection comes to serve: over a new socket, or the same one after a recheck.
        this.serving$ = connection$.pipe(
            map((state) => SERVING_NODES.includes(state.node)),
            distinctUntilChanged(),
            filter((serves) => serves),
            withLatestFrom(openSocketNumber$),
            map(([, number]) => number),
            filter((number): number is number => number !== undefined)
        );

        this.holding = held.connect();
    }

    /**
     * The held socket, once open: at once if it is, when it opens if not.
     *
     * @returns One emission once it is open; errors if it closes first, or if no socket is held.
     */
    socketOpen$(): Observable<void> {
        return this.held$.pipe(
            take(1),
            switchMap((socket) =>
                socket === undefined
                    ? this.url$.pipe(
                          take(1),
                          switchMap((url) => throwError(() => new Error(`No websocket to ${url} is held.`)))
                      )
                    : race(
                          socket.opened$,
                          socket.closed$.pipe(
                              switchMap((event) =>
                                  throwError(
                                      () => new Error(`The websocket to ${socket.url} closed before it opened (${event.code}).`)
                                  )
                              )
                          )
                      )
            )
        );
    }

    /** Drops the held socket, and the next one opens. */
    public forceReconnect(): void {
        this.reconnect.next();
    }

    /** Connects again after giving up. */
    public retry(): void {
        this.retry$.next();
    }

    /** Closes the socket and completes every stream; once the machine has stopped. */
    end(): void {
        this.holding.unsubscribe();
        this.outgoing.complete();
        this.failed.complete();
    }

    /**
     * Sends `value` on the socket numbered `socket` (as `serving$` gives it),
     * only while it is the held one: what belongs to one socket, such as
     * unsubscribing from a subscription made on it, never reaches the next.
     *
     * @param socket The socket's number.
     * @param value The message.
     */
    nextOn(socket: number, value: T): void {
        this.outgoing.next({ message: value, socket });
    }

    override next(value: T): void {
        this.outgoing.next({ message: value, socket: undefined });
    }
    /** Errors every subscriber, closes the socket and moves the machine to `closed`. */
    override error(err: unknown): void {
        this.failed.error(err);
        this.close$.next();
    }
    /** Completes every subscriber, closes the socket and moves the machine to `closed`. */
    override complete(): void {
        this.close$.next();
    }
    override subscribe(observerOrNext?: Partial<Observer<T>> | ((value: T) => void)): Subscription {
        return this.messages$.pipe(takeUntil(this.close$)).subscribe(observerOrNext);
    }
    /**
     * Messages for one stream on the shared socket: on each socket the
     * machine comes to serve over, `subMsg` is sent on it, and `unsubMsg` is
     * sent on it when that ends (the next socket serving, or the stream being
     * unsubscribed), so it never reaches another socket.
     */
    multiplex<R>(subMsg: () => T, unsubMsg: () => T, messageFilter: (value: T) => boolean): Observable<R> {
        return this.serving$.pipe(
            switchMap((socket) =>
                // Listened for first, then subscribed on this socket; unsubscribed on it when it ends here.
                merge(
                    this.pipe(filter(messageFilter)),
                    defer(() => {
                        this.nextOn(socket, subMsg());
                        return EMPTY;
                    })
                ).pipe(finalize(() => this.nextOn(socket, unsubMsg())))
            ),
            map((message) => message as unknown as R),
            takeUntil(this.close$)
        );
    }
}

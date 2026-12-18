import { isNode } from '@yaw-rx/ystate/selectors';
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
import { type ChannelClose, type ConnectionChannel, type ReceivedMessage, type SentMessage } from './channel2.js';
import { SERVING_NODES } from '../../connection2.js';
import { type WebSocketConnectionState, type WebSocketConnectionWithWrongNetworkState } from './websocketConnection2.js';
import { type TransportFailure, closeTransportFailure } from '../../probe/check2.js';
import { type HealthCheckTimings } from '../../healthCheckTimings2.js';

/**
 * An RPC node's heartbeat: the socket's test query. `ping` is sent when a
 * check of the connection has seen nothing come in for `intervalMs`, and its
 * reply passes the check.
 */
export interface WebSocketHeartbeat<TOut, TIn> {
    /** The message sent as the test query. */
    ping: TOut;
    /** Whether a received message is the reply to `ping`; replies are not passed on to the socket's subscribers. */
    isPong: (message: TIn) => boolean;
    /** How long a check waits for something to come in before it sends `ping`, in ms. */
    intervalMs: number;
    /** How long `ping` may take to be answered, in ms (default: `healthCheckTimeoutMs`). */
    timeoutMs?: number;
}

/**
 * How a socket's text becomes a message: the message, or `undefined` for text
 * of no shape the socket knows, which is dropped with a warning.
 */
export type WebSocketDecode<TIn> = (text: string) => TIn | undefined;

/**
 * Extension of WebSocketSubjectConfig with the connection machine's
 * settings: the heartbeat, the attempts allowed and the timings
 * (`healthCheckTimeoutMs` bounds opening and the check;
 * `healthCheckIntervalMs` paces an RPC node's heartbeat). Its sockets carry
 * text: rxjs's `serializer` and `deserializer` turn a frame into text and
 * back (default: the frame's data as it is), and the socket turns its
 * messages into text with `JSON.stringify` and its text into messages with
 * its `WebSocketDecode`.
 *
 * @template TOut What the socket sends.
 * @template TIn What the socket receives.
 */
export interface ReconnectingWebSocketConfig<TOut, TIn> extends WebSocketSubjectConfig<string>, HealthCheckTimings {
    /** The socket's test query, for its probe. */
    heartbeat?: WebSocketHeartbeat<TOut, TIn>;
    /** How many attempts may fail in a row before giving up (default: no limit). */
    maxFailedAttempts?: number;
    /**
     * The endpoint's addresses, in order: each attempt to connect goes to the
     * one its failed attempts in a row pick, so a failed attempt moves on to
     * the next and the list wraps round (default: `url` alone).
     */
    urls?: readonly string[];
}

/** The nodes the socket is held in: while it is checked, and while it serves. */
const HOLDING_NODES: readonly (WebSocketConnectionState | WebSocketConnectionWithWrongNetworkState)['node'][] = ['connecting', ...SERVING_NODES];

/**
 * The address an attempt to connect goes to. A stretch of nodes that hold a socket starts in `connecting`, whose
 * failed checks in a row pick the address in turn through the list, or in `ready` when the machine starts there, on
 * its own address. A state of any other node holds no socket, so its address is never used.
 *
 * @param state A state of the connection machine.
 * @param urls The endpoint's addresses.
 * @returns The address.
 */
const urlOfAttempt = (state: WebSocketConnectionState | WebSocketConnectionWithWrongNetworkState, urls: readonly string[]): string => {
    if (isNode('connecting')(state)) return urls[state.data.failedChecks % urls.length];
    if (isNode('ready')(state)) return state.data.uri;
    return urls[0];
};

/** A message to send, and the number of the socket it is for, if it is for one socket only. */
interface Outgoing<TOut> {
    message: TOut;
    socket: number | undefined;
}

/** Whether the connection's node holds a socket, and the address its attempt goes to. */
interface SocketHolding {
    holds: boolean;
    url: string;
}

/** A stretch of nodes that hold one socket, or none: the address, and the socket's number. */
interface NumberedSocketHolding {
    holds: boolean;
    url: string;
    number: number;
}

/** The held socket ending: why, and the address it was to. */
export interface SocketDropped {
    error: string;
    url: string;
}

/** One socket the connection holds: its number, and what happens on it while it is held. */
interface HeldSocket<TOut, TIn> {
    /** Its number: one more than the socket the connection held before it. */
    number: number;
    /** The URL it connects to. */
    url: string;
    /** Once, when it opens. */
    opened$: Observable<void>;
    /** Once, when it closes, with the close event. */
    closed$: Observable<CloseEvent>;
    /** Every message it receives, until it closes. */
    received$: Observable<TIn>;
    /** Every message sent on it, with when it was sent. */
    sent$: Observable<SentMessage<TOut>>;
}

/**
 * One socket to `url`, opened when subscribed and closed when unsubscribed.
 * Its subscription holds it: it receives, and every outgoing message for it
 * (one for no socket in particular, or for its number) goes into it. rxjs's
 * `WebSocketSubject` carries the text, and reports opening and closing
 * through observers, which are bridged to `opened$` and `closed$`. Text that
 * `decode` knows no shape for is dropped with a warning.
 *
 * @param url The URL.
 * @param config The socket's configuration.
 * @param decode How its text becomes a message.
 * @param number The socket's number.
 * @param outgoing$ Every message to send, and the socket each is for.
 * @returns The held socket, once; its subscription holds the socket.
 */
function heldSocket$<TOut, TIn>(
    url: string,
    config: WebSocketSubjectConfig<string>,
    decode: WebSocketDecode<TIn>,
    number: number,
    outgoing$: Observable<Outgoing<TOut>>
): Observable<HeldSocket<TOut, TIn>> {
    return new Observable<HeldSocket<TOut, TIn>>((subscriber) => {
        const opened = new ReplaySubject<void>(1);
        const closed = new ReplaySubject<CloseEvent>(1);
        const socket = webSocket<string>({
            serializer: (text) => text,
            deserializer: ({ data }) => String(data),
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
            mergeMap((text) => {
                const message = decode(text);
                if (message !== undefined) return of(message);
                console.warn(`${url} sent a message of no known shape, which was dropped: ${text}`);
                return EMPTY;
            }),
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
                mergeMap((waiting: TOut[]) => from(waiting))
            ),
            forThisSocket$
        ).pipe(
            takeUntil(closed),
            map((message): SentMessage<TOut> => ({ at: Date.now(), message })),
            share()
        );
        const holding = received$.subscribe();
        holding.add(sent$.pipe(map(({ message }) => JSON.stringify(message))).subscribe(socket));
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
const channelClose = (event: CloseEvent): ChannelClose =>
    event.wasClean
        ? { closed: 'byEndpoint', at: Date.now(), code: event.code, reason: event.reason }
        : { closed: 'lostWithoutCloseFrame', at: Date.now() };

/**
 * A websocket whose socket follows its connection machine
 * (`WebSocketConnectionGraph`): a new socket when the machine enters a node
 * that holds one (`connecting`, `ready`, `overwhelmed`) from one that does
 * not, kept while it holds one, and closed in every other node. Like rxjs's
 * `WebSocketSubject`, `next` sends, subscribing receives, `complete` closes
 * and `multiplex` runs one stream on the shared socket. What it sends and
 * what it receives are two types, as a protocol's requests and its replies
 * are.
 *
 * - `channel`: everything sent and received on its sockets, and how each
 *   one closed, our own closes included.
 * - `transportFailures$`: each socket the endpoint closed or that was lost.
 * - `serving$`: each socket's number, each time the machine comes to serve over it.
 * - `nextOn(socket, message)` sends only while that socket is the held one.
 * - Its subscribers get every message received but the heartbeat's replies.
 *
 * @template TOut What the socket sends.
 * @template TIn What the socket receives.
 */
export class ReconnectingWebSocketSubject<TOut, TIn> extends Observable<TIn> {
    /** The owner asks to connect again after giving up. */
    readonly retry$ = new Subject<void>();
    /** The owner is closing the socket. */
    readonly close$ = new Subject<void>();
    /** The URL the socket connects to, as it changes: the first of the endpoint's addresses, then each attempt's. */
    readonly url$: Observable<string>;
    /** Each socket's number, each time the machine comes to serve over it: a new socket, or the same one after a recheck. */
    readonly serving$: Observable<number>;
    /** Everything that went through the sockets, in both directions, and how each one closed. */
    readonly channel: ConnectionChannel<TOut, TIn>;
    /** Each socket the endpoint closed or that was lost. */
    readonly transportFailures$: Observable<TransportFailure>;
    /** A reconnect asked for with `forceReconnect()`. */
    readonly reconnectRequested$: Observable<SocketDropped>;
    /** The held socket ending, for a connection that follows its socket alone: a transport failure, or a reconnect asked for. */
    readonly dropped$: Observable<SocketDropped>;
    private readonly held$: Observable<HeldSocket<TOut, TIn> | undefined>;
    private readonly outgoing = new Subject<Outgoing<TOut>>();
    private readonly reconnect = new Subject<void>();
    private readonly failed = new Subject<never>();
    private readonly messages$: Observable<TIn>;
    private readonly holding: Subscription;

    /**
     * @param config The socket's configuration, the heartbeat and the timings.
     * @param decode How its text becomes a message.
     * @param connection$ The connection machine's states, from `currentNode$`.
     */
    constructor(config: ReconnectingWebSocketConfig<TOut, TIn>, decode: WebSocketDecode<TIn>, connection$: Observable<WebSocketConnectionState | WebSocketConnectionWithWrongNetworkState>) {
        // Its subscribers get the messages received, until it is closed.
        super((subscriber) => this.messages$.pipe(takeUntil(this.close$)).subscribe(subscriber));
        const urls = config.urls ?? [config.url];

        // A socket per stretch of nodes that hold one, at the URL of the attempt that starts it, numbered in turn.
        const held = connectable(
            connection$.pipe(
                map((state): SocketHolding => ({ holds: HOLDING_NODES.includes(state.node), url: urlOfAttempt(state, urls) })),
                distinctUntilChanged((previous, next) => previous.holds === next.holds),
                scan(
                    (last: NumberedSocketHolding, { holds, url }: SocketHolding): NumberedSocketHolding => ({
                        holds,
                        url,
                        number: holds ? last.number + 1 : last.number,
                    }),
                    { holds: false, url: urls[0], number: 0 }
                ),
                switchMap(
                    ({ holds, url, number }): Observable<HeldSocket<TOut, TIn> | undefined> =>
                        holds ? heldSocket$(url, config, decode, number, this.outgoing) : of(undefined)
                )
            ),
            { connector: () => new ReplaySubject<HeldSocket<TOut, TIn> | undefined>(1), resetOnDisconnect: false }
        );
        this.held$ = held;
        this.url$ = held.pipe(
            filter((socket) => socket !== undefined),
            map((socket) => socket.url),
            startWith(urls[0]),
            distinctUntilChanged(),
            shareReplay({ bufferSize: 1, refCount: false })
        );

        const sent$: Observable<SentMessage<TOut>> = this.held$.pipe(
            switchMap((socket) => socket?.sent$ ?? EMPTY),
            share()
        );
        const received$: Observable<ReceivedMessage<TIn>> = this.held$.pipe(
            switchMap((socket) => socket?.received$ ?? EMPTY),
            map((message): ReceivedMessage<TIn> => ({ at: Date.now(), message })),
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
                    socket?.closed$.pipe(map(channelClose)) ?? EMPTY
                )
            ),
            share()
        );
        this.channel = { sent$, received$, closes$ };

        this.transportFailures$ = closes$.pipe(
            map(closeTransportFailure),
            filter((failure) => failure !== undefined)
        );
        this.reconnectRequested$ = this.reconnect.pipe(
            withLatestFrom(this.url$),
            map(([, url]): SocketDropped => ({ error: `Reconnect requested for ${url}.`, url }))
        );
        this.dropped$ = merge(
            this.transportFailures$.pipe(
                withLatestFrom(this.url$),
                map(([{ reason, code }, url]): SocketDropped => ({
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
            filter((number) => number !== undefined)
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
    nextOn(socket: number, value: TOut): void {
        this.outgoing.next({ message: value, socket });
    }

    /** Sends `value` on the held socket, or on the next one once it opens. */
    next(value: TOut): void {
        this.outgoing.next({ message: value, socket: undefined });
    }
    /** Errors every subscriber, closes the socket and stops the machine. */
    error(err: unknown): void {
        this.failed.error(err);
        this.close$.next();
    }
    /** Completes every subscriber, closes the socket and stops the machine. */
    complete(): void {
        this.close$.next();
    }
    /**
     * Messages for one stream on the shared socket: on each socket the
     * machine comes to serve over, `subMsg` is sent on it, and `unsubMsg` is
     * sent on it when that ends (the next socket serving, or the stream being
     * unsubscribed), so it never reaches another socket.
     */
    multiplex<R extends TIn>(subMsg: () => TOut, unsubMsg: () => TOut, messageFilter: (value: TIn) => value is R): Observable<R> {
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
            takeUntil(this.close$)
        );
    }
}

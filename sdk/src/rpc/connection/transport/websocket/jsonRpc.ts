import { catchError, defer, EMPTY, filter, finalize, map, merge, type Observable, of, switchMap, take, throwError, timeout } from 'rxjs';
import { messageOf } from '../../../../utils/messageOf.js';
import { requestErrorCode } from '../../../eth/eip1193.js';
import { type ReconnectingWebSocketSubject, type WebSocketHeartbeat } from './websocket.js';
import { type WebSocketMessageKinds } from './websocketConnection.impl.js';
import {
    type PooledSubscribe,
    type SeatedSubscriptionEvent,
    type SeatPriority,
    type SubscriptionEvent,
    SubscriptionRefusedError,
} from './seatPool.js';

/**
 * JSON-RPC over a reconnecting websocket, as Solana and Ethereum nodes serve
 * it: what is common to both. What each vendor's endpoints send when they
 * hold too many subscriptions or send too many pushes lives with that vendor.
 */

/** A JSON-RPC message received on a node's websocket. */
interface JsonRpcMessage {
    id?: number | string;
    result?: unknown;
    error?: { code?: number; message?: string };
    params?: { subscription?: number | string; result?: unknown };
}

/**
 * Builds a JSON-RPC request with an id of its own, so its reply is told
 * apart from every other on any socket.
 *
 * @param method The method.
 * @param params Its params.
 * @returns The request.
 */
function request(method: string, params: unknown[]) {
    return { jsonrpc: '2.0', id: crypto.randomUUID(), method, params };
}

/** The EIP-1193 code for a provider that is disconnected from every chain: a request that got no reply. */
const DISCONNECTED = 4900;

/**
 * One JSON-RPC request on a reconnecting websocket, answered by the reply
 * carrying its id: the reply is listened for before the request is sent. A
 * request the socket cannot carry, or that gets no reply within
 * `timeoutMs`, fails with EIP-1193's disconnected code (4900); a reply
 * carrying an error fails with that error's code and message.
 *
 * @param socket The reconnecting websocket.
 * @param method The method.
 * @param params Its params.
 * @param timeoutMs How long to wait for the reply.
 * @param socketNumber The socket to send it on, as `serving$` numbers them; when left out, the socket held now.
 * @returns The reply's result, once.
 */
export function jsonRpcRequest$(
    socket: ReconnectingWebSocketSubject<unknown>,
    method: string,
    params: unknown[],
    timeoutMs: number,
    socketNumber?: number
): Observable<unknown> {
    return defer(() => {
        const sent = request(method, params);
        // The reply is listened for first, then the request is sent.
        return merge(
            socket.pipe(
                map((value) => value as JsonRpcMessage),
                filter((message) => message.id === sent.id)
            ),
            defer(() => {
                if (socketNumber === undefined) socket.next(sent);
                else socket.nextOn(socketNumber, sent);
                return EMPTY;
            })
        ).pipe(take(1));
    }).pipe(
        timeout(timeoutMs),
        catchError((error: unknown) =>
            throwError(() =>
                Object.assign(new Error(`${method} got no reply: ${messageOf(error)}`), { code: DISCONNECTED })
            )
        ),
        map((message) => {
            if (message.error !== undefined)
                throw Object.assign(new Error(message.error.message ?? `${method} failed.`), {
                    code: message.error.code,
                });
            return message.result;
        })
    );
}

/** The id of an RPC node's heartbeat request, which its reply carries. */
const HEARTBEAT_ID = 'heartbeat';

/**
 * The heartbeat of an RPC node's websocket: a JSON-RPC request, sent once
 * nothing has been received for an interval, whose reply proves the socket
 * alive. A node replies to every request carrying an id, with an answer or
 * with an error for a method it does not serve, so any reply counts; a
 * socket that receives nothing for two intervals counts as dropped.
 *
 * @param intervalMs How long without receiving anything before sending it.
 * @returns The heartbeat.
 */
export function jsonRpcHeartbeat(intervalMs: number): WebSocketHeartbeat<unknown> {
    return {
        ping: { jsonrpc: '2.0', id: HEARTBEAT_ID, method: 'ping', params: [] },
        isPong: (message) =>
            typeof message === 'object' && message !== null && 'id' in message && message.id === HEARTBEAT_ID,
        intervalMs,
    };
}

/**
 * How an RPC node's websocket messages are told apart, Ethereum's and
 * Solana's alike: a message received that names a subscription is a push,
 * any other a reply; a message sent whose method unsubscribes
 * (`eth_unsubscribe`, `accountUnsubscribe`) is an unsubscribe, one whose
 * method subscribes (`eth_subscribe`, `accountSubscribe`) a subscribe, any
 * other a request.
 */
export const jsonRpcMessageKinds: WebSocketMessageKinds<unknown> = {
    received: (message) =>
        typeof message === 'object' && message !== null && (message as JsonRpcMessage).params?.subscription !== undefined
            ? 'push'
            : 'reply',
    sent: (message) => {
        const method = typeof message === 'object' && message !== null ? (message as { method?: unknown }).method : undefined;
        if (typeof method !== 'string') return 'request';
        if (/unsubscribe$/i.test(method)) return 'unsubscribe';
        if (/subscribe$/i.test(method)) return 'subscribe';
        return 'request';
    },
};

/**
 * The JSON-RPC error a received message carries, if it carries one: what a
 * vendor reads to tell why its endpoint refused something.
 *
 * @param message A message received.
 * @returns Its error's code and message, or `undefined`.
 */
export const jsonRpcErrorOf = (message: unknown): { code?: number; message?: string } | undefined =>
    typeof message === 'object' && message !== null ? (message as JsonRpcMessage).error : undefined;

/** What to subscribe to on an RPC node's websocket: the subscribe method, its params, and the matching unsubscribe method. */
export type JsonRpcSubscription = { subscribeMethod: string; params: unknown[]; unsubscribeMethod: string };

/**
 * One JSON-RPC subscription on one of the connection's sockets, the one
 * numbered `socketNumber`. Its subscribe is sent on that socket; its reply
 * gives the subscription id, which is the node accepting it
 * (`acknowledged`); notifications carrying that id are passed on; when it
 * ends, its unsubscribe is sent on that same socket, so it never reaches
 * another one, and is dropped if that socket has already gone. A subscribe
 * the node refuses errors with `SubscriptionRefusedError`, carrying the
 * node's own message; one that gets no reply errors with EIP-1193's
 * disconnected code (4900). Making it again on the next socket is the seat
 * pool's job.
 *
 * @param socket The reconnecting websocket.
 * @param socketNumber The socket to make it on, as `serving$` numbers them.
 * @param subscription What to subscribe to.
 * @param timeoutMs How long to wait for the subscribe's reply.
 * @returns The node accepting it, then each notification's result.
 */
export function jsonRpcSubscriptionOnSocket$<TResult>(
    socket: ReconnectingWebSocketSubject<unknown>,
    socketNumber: number,
    { subscribeMethod, params, unsubscribeMethod }: JsonRpcSubscription,
    timeoutMs: number
): Observable<SubscriptionEvent<TResult>> {
    return jsonRpcRequest$(socket, subscribeMethod, params, timeoutMs, socketNumber).pipe(
        // No reply ends it with that error; a reply refusing it ends it with `SubscriptionRefusedError`.
        catchError((error: unknown) =>
            throwError(() =>
                requestErrorCode(error) === DISCONNECTED
                    ? error
                    : new SubscriptionRefusedError(`${subscribeMethod} was refused: ${messageOf(error)}`, requestErrorCode(error))
            )
        ),
        switchMap((subscriptionId) =>
            merge(
                of<SubscriptionEvent<TResult>>({ kind: 'acknowledged' }),
                socket.pipe(
                    map((value) => value as JsonRpcMessage),
                    filter((message) => message.params?.subscription === subscriptionId),
                    map((message): SubscriptionEvent<TResult> => ({ kind: 'notification', result: message.params?.result as TResult }))
                )
            ).pipe(
                // When it ends on this socket, it is unsubscribed on this socket; no reply is waited for.
                finalize(() => socket.nextOn(socketNumber, request(unsubscribeMethod, [subscriptionId])))
            )
        )
    );
}

/** Requests and subscriptions over an RPC node's websocket. */
export interface WebSocketRpc {
    /** One JSON-RPC request: the reply's result, once. */
    request$(method: string, params: unknown[]): Observable<unknown>;
    /**
     * One JSON-RPC subscription, through the seat pool: `hasSeat` or `noSeat` as that changes, and while it has a
     * seat, `acknowledged` each time the node accepts it on a socket and each notification's result. It carries on
     * across sockets; it errors when the node refuses it.
     */
    subscription$<TResult>(subscription: JsonRpcSubscription, priority: SeatPriority): Observable<SeatedSubscriptionEvent<TResult>>;
}

/**
 * The client of an RPC node's websocket: its requests go onto the socket,
 * and its subscriptions ask the seat pool for a seat.
 *
 * @param socket The reconnecting websocket.
 * @param timeoutMs How long a request waits for its reply, once sent.
 * @param subscribe$ The seat pool's way in, on the asking machine's behalf.
 * @returns The client.
 */
export function webSocketRpc(
    socket: ReconnectingWebSocketSubject<unknown>,
    timeoutMs: number,
    subscribe$: PooledSubscribe<JsonRpcSubscription>
): WebSocketRpc {
    return {
        request$: (method, params) => jsonRpcRequest$(socket, method, params, timeoutMs),
        subscription$: <TResult>(subscription: JsonRpcSubscription, priority: SeatPriority) => subscribe$<TResult>(subscription, priority),
    };
}

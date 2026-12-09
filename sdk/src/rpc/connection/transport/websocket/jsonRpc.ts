import { catchError, defer, EMPTY, filter, finalize, map, merge, type Observable, of, switchMap, take, throwError, timeout } from 'rxjs';
import { messageOf } from '../../../../utils/messageOf.js';
import {
    type InferSchemaType,
    isAnything,
    isEitherField,
    isExactStructure,
    isNull,
    isNumber,
    isOptionalField,
    isString,
} from '../../../../utils/validation/index.js';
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

/** A JSON-RPC request's id, which its reply carries. */
const isRequestId = isEitherField(isNumber, isString);

/** A reply carrying its result. */
const resultReplySchema = { jsonrpc: '2.0', id: isRequestId, result: isAnything };

/** A reply carrying an error; a node that could not read the request answers it with no id, or a null one. */
const errorReplySchema = {
    jsonrpc: '2.0',
    id: isOptionalField(isEitherField(isRequestId, isNull)),
    error: { code: isNumber, message: isString, data: isOptionalField(isAnything) },
};

/** A push for a subscription. */
export const pushSchema = { jsonrpc: '2.0', method: isString, params: { subscription: isRequestId, result: isAnything } };

/** A message an RPC node's websocket receives: a reply with its result, a reply with an error, or a push. */
export type JsonRpcReceived =
    | InferSchemaType<typeof resultReplySchema>
    | InferSchemaType<typeof errorReplySchema>
    | InferSchemaType<typeof pushSchema>;

/**
 * Whether a message received is a push for a subscription: the only one of
 * the three that names a method.
 *
 * @param message A message received.
 * @returns `true` for a push.
 */
export const isJsonRpcPush = (message: JsonRpcReceived) => 'method' in message;

/**
 * Whether a message received is a reply to a request, with its result or with an error.
 *
 * @param message A message received.
 * @returns `true` for a reply.
 */
const isJsonRpcReply = (message: JsonRpcReceived) => 'result' in message || 'error' in message;

/**
 * Whether a message received is a reply carrying an error.
 *
 * @param message A message received.
 * @returns `true` for an error reply.
 */
export const isJsonRpcErrorReply = (message: JsonRpcReceived) => 'error' in message;

/**
 * Whether a value is a JSON-RPC message an RPC node's websocket receives.
 * Messages come from outside, so they are checked, not assumed.
 *
 * @param value A value parsed from a message.
 * @returns `true` for a reply with its result, a reply with an error, or a push.
 */
const isJsonRpcReceived = (value: unknown) =>
    isExactStructure(value, resultReplySchema) || isExactStructure(value, errorReplySchema) || isExactStructure(value, pushSchema);

/**
 * How an RPC node's websocket text becomes a JSON-RPC message.
 *
 * @param text A message's text.
 * @returns The message, or `undefined` for one of no JSON-RPC shape.
 */
export const decodeJsonRpc = (text: string): JsonRpcReceived | undefined => {
    const message: unknown = JSON.parse(text);
    return isJsonRpcReceived(message) ? message : undefined;
};

/**
 * Builds a JSON-RPC request, by default with an id of its own, so its reply
 * is told apart from every other on any socket.
 *
 * @param method The method.
 * @param params Its params.
 * @param id Its id (default: a new one).
 * @returns The request.
 */
function request(method: string, params: unknown[], id: string = crypto.randomUUID()) {
    return { jsonrpc: '2.0', id, method, params };
}

/** A JSON-RPC request, as an RPC node's websocket sends it. */
export type JsonRpcRequest = ReturnType<typeof request>;

/** An RPC node's reconnecting websocket: JSON-RPC requests out, replies and pushes in. */
export type JsonRpcSocket = ReconnectingWebSocketSubject<JsonRpcRequest, JsonRpcReceived>;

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
    socket: JsonRpcSocket,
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
                filter(isJsonRpcReply),
                filter((reply) => reply.id === sent.id)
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
        map((reply) => {
            if (isJsonRpcErrorReply(reply)) throw Object.assign(new Error(reply.error.message), { code: reply.error.code });
            return reply.result;
        })
    );
}

/** The id of an RPC node's heartbeat request, which its reply carries. */
const HEARTBEAT_ID = 'heartbeat';

/**
 * The heartbeat of an RPC node's websocket: a JSON-RPC request, sent once
 * nothing has been received for an interval, whose reply proves the socket
 * alive. Not every endpoint replies to a method it does not serve (Helius
 * leaves `ping` unanswered, where Solana's public endpoint answers it with
 * `-32601`), so the request is one of the chain's own methods every node
 * serves, given by the vendor. Any reply carrying its id counts, an error
 * included: the node answered.
 *
 * @param method A method every node of the chain serves, with no params.
 * @param intervalMs How long without receiving anything before sending it.
 * @returns The heartbeat.
 */
export function jsonRpcHeartbeat(method: string, intervalMs: number): WebSocketHeartbeat<JsonRpcRequest, JsonRpcReceived> {
    return {
        ping: request(method, [], HEARTBEAT_ID),
        isPong: (message) => isJsonRpcReply(message) && message.id === HEARTBEAT_ID,
        intervalMs,
    };
}

/**
 * How an RPC node's websocket messages are told apart, Ethereum's and
 * Solana's alike: a message received that is a push is a push, any other a
 * reply; a request sent whose method unsubscribes (`eth_unsubscribe`,
 * `accountUnsubscribe`) is an unsubscribe, one whose method subscribes
 * (`eth_subscribe`, `accountSubscribe`) a subscribe, any other a request.
 */
export const jsonRpcMessageKinds: WebSocketMessageKinds<JsonRpcRequest, JsonRpcReceived> = {
    received: (message) => (isJsonRpcPush(message) ? 'push' : 'reply'),
    sent: ({ method }) => {
        if (/unsubscribe$/i.test(method)) return 'unsubscribe';
        if (/subscribe$/i.test(method)) return 'subscribe';
        return 'request';
    },
};

/**
 * The JSON-RPC error a reply read from outside carries, if it carries one:
 * what an Ethereum node's HTTP reply says when it turns a call away.
 *
 * @param reply A reply, as parsed.
 * @returns Its error's code, message and data, or `undefined`.
 */
export const jsonRpcErrorOf = (reply: unknown) => (isExactStructure(reply, errorReplySchema) ? reply.error : undefined);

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
    socket: JsonRpcSocket,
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
                    filter(isJsonRpcPush),
                    filter((push) => push.params.subscription === subscriptionId),
                    map((push): SubscriptionEvent<TResult> => ({ kind: 'notification', result: push.params.result as TResult }))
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
    socket: JsonRpcSocket,
    timeoutMs: number,
    subscribe$: PooledSubscribe<JsonRpcSubscription>
): WebSocketRpc {
    return {
        request$: (method, params) => jsonRpcRequest$(socket, method, params, timeoutMs),
        subscription$: <TResult>(subscription: JsonRpcSubscription, priority: SeatPriority) => subscribe$<TResult>(subscription, priority),
    };
}

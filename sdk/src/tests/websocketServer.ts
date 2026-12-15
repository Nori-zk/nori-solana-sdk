import { startProbeMachine } from '../rpc/connection/probe/connectionProbe.impl.js';
import { NEVER, of } from 'rxjs';
import { startTestNetwork } from './testUtils.js';
import { checkFailedWith, checkPassedNow } from '../rpc/connection/probe/check.js';
import { type InferSchemaType, isAnything, isArray, isExactStructure, isOneOf, isString } from '../utils/validation/index.js';

/** A JSON-RPC request as the server receives it: what the sdk's websocket sends. */
const requestSchema = { jsonrpc: isOneOf(['2.0']), id: isString, method: isString, params: isArray(isAnything) };

/** A JSON-RPC request as the server receives it. */
export type JsonRpcRequest = InferSchemaType<typeof requestSchema>;

/**
 * How the server answers one request: a result, an error, "method not found"
 * (`undefined`, as a node answers what it does not serve), or no reply at all.
 */
export type Reply = { result: unknown } | { error: { code: number; message: string } } | 'noReply' | undefined;

/** How a socket the server drops ends: with a close frame, its code and reason, or lost without one. */
export type Drop = { code: number; reason: string } | 'lostWithoutCloseFrame';

/** One socket a client opened on the server. */
export interface ServerSocket {
    /** Which socket this is, in the order they opened. */
    readonly index: number;
    /** The URL it was opened to. */
    readonly url: string;
    /** 0 while opening, 1 while open, 3 once closed. */
    readyState: number;
    /** The server drops the socket. */
    drop(how?: Drop): void;
    /** The server sends a message on the socket, as it would a push. */
    push(message: unknown): void;
}

/**
 * A websocket server answering JSON-RPC requests with `answer`, behind the
 * `WebSocketCtor` a connection opens its sockets with, as a node's websocket
 * endpoint does. A request `answer` leaves unanswered gets "method not
 * found", as a node replies to any request carrying an id, the heartbeat's
 * ping included; `silent.on` stops every reply, as a socket whose other end
 * went away. A socket opened to a URL in `downUrls` is lost before it opens,
 * as one to an endpoint that is down.
 *
 * @param answer How it answers each request, given the socket it came on.
 * @returns The socket constructor, every socket opened, every request received, `silent`, `downUrls`, the newest
 *   open socket, and `notify(subscription, result)`, which pushes a subscription's notification on it.
 */
export function websocketServer(answer: (request: JsonRpcRequest, socket: ServerSocket) => Reply) {
    const sockets: ServerSocket[] = [];
    const received: (JsonRpcRequest & { socket: number; url: string })[] = [];
    const silent = { on: false };
    const downUrls = new Set<string>();
    class FakeSocket implements ServerSocket {
        readonly index = sockets.length;
        readyState = 0;
        binaryType = 'blob';
        onopen: ((event: unknown) => void) | null = null;
        onclose: ((event: { code: number; reason: string; wasClean: boolean }) => void) | null = null;
        onerror: ((event: unknown) => void) | null = null;
        onmessage: ((event: { data: string }) => void) | null = null;

        constructor(readonly url: string) {
            sockets.push(this);
            setTimeout(() => {
                if (downUrls.has(url)) {
                    this.drop('lostWithoutCloseFrame');
                    return;
                }
                this.readyState = 1;
                this.onopen?.({});
            }, 0);
        }

        send(data: string) {
            const request: unknown = JSON.parse(data);
            if (!isExactStructure(request, requestSchema)) throw new Error(`The server received what is no JSON-RPC request: ${data}`);
            received.push({ ...request, socket: this.index, url: this.url });
            if (silent.on) return;
            const answered = answer(request, this);
            if (answered === 'noReply') return;
            const reply = answered ?? { error: { code: -32601, message: 'Method not found' } };
            this.push({ jsonrpc: '2.0', id: request.id, ...reply });
        }

        close() {
            if (this.readyState === 3) return;
            this.readyState = 3;
            setTimeout(() => this.onclose?.({ code: 1000, reason: '', wasClean: true }), 0);
        }

        drop(how: Drop = 'lostWithoutCloseFrame') {
            if (this.readyState === 3) return;
            this.readyState = 3;
            this.onclose?.(
                how === 'lostWithoutCloseFrame'
                    ? { code: 1006, reason: '', wasClean: false }
                    : { code: how.code, reason: how.reason, wasClean: true }
            );
        }

        push(message: unknown) {
            setTimeout(() => {
                if (this.readyState === 1) this.onmessage?.({ data: JSON.stringify(message) });
            }, 0);
        }
    }
    const current = (): ServerSocket | undefined => sockets.filter((socket) => socket.readyState === 1).at(-1);
    return {
        WebSocketCtor: FakeSocket as unknown as new (url: string) => WebSocket,
        sockets,
        received,
        silent,
        downUrls,
        current,
        /** Pushes a notification for `subscription` on the newest open socket, as `eth_subscription` (Ethereum's shape). */
        notify: (subscription: string, result: unknown) =>
            current()?.push({ jsonrpc: '2.0', method: 'eth_subscription', params: { subscription, result } }),
    };
}

/**
 * The subscriptions a server accepted: each `eth_subscribe` gets an id of its
 * own, and `ids` holds them in the order they were made, with the socket each
 * was made on.
 *
 * @returns The answer to a subscribe, and the ids handed out.
 */
export function subscriptionIds() {
    const ids: { id: string; socket: number }[] = [];
    return {
        ids,
        subscribe: (socket: ServerSocket): Reply => {
            const id = `0x${(ids.length + 1).toString(16)}`;
            ids.push({ id, socket: socket.index });
            return { result: id };
        },
    };
}

/** A network that stays online: a real network machine whose checks always pass. */
export const online = startTestNetwork(60_000).network;

/**
 * The network's probe as the pools use it: a forced check passes while
 * `internet.up`, and fails otherwise.
 *
 * @returns The probe, and the switch.
 */
export function networkProbe() {
    const internet = { up: true };
    return {
        internet,
        probe: startProbeMachine({
            scheduled$: () => NEVER,
            forced: () => ({
                transportFailure: undefined,
                check$: () => of(internet.up ? checkPassedNow() : checkFailedWith({ reason: 'The internet is down.' })),
            }),
        }),
    };
}

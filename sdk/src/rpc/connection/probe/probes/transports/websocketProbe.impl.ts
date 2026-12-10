import { defer, EMPTY, filter, map, merge, type Observable, take, timeout } from 'rxjs';
import { type ReconnectingWebSocketSubject, type WebSocketHeartbeat } from '../../../transport/websocket/websocket.js';
import { type ConnectionProbeMachine, createConnectionProbeMachine } from '../../connectionProbe.impl.js';

/**
 * The socket's test query, from its heartbeat: the reply listened for, then
 * `ping` sent, which errors with no reply within `timeoutMs` of being sent.
 * A ping waits for no turn, so it is sent as the test query starts.
 *
 * @param socket The reconnecting websocket.
 * @param heartbeat Its heartbeat.
 * @returns The test query, given how long the ping may go unanswered once sent, in ms: the reply once.
 */
const pingTestQuery =
    <TOut, TIn>(socket: ReconnectingWebSocketSubject<TOut, TIn>, heartbeat: WebSocketHeartbeat<TOut, TIn>) =>
    (timeoutMs: number): Observable<TIn> =>
        merge(
            socket.channel.received$.pipe(
                map(({ message }) => message),
                filter(heartbeat.isPong)
            ),
            defer(() => {
                socket.next(heartbeat.ping);
                return EMPTY;
            })
        ).pipe(take(1), timeout(timeoutMs));

/**
 * Starts a websocket's probe (`ConnectionProbeGraph`), used for Ethereum's,
 * Solana's and Nori's websockets: its checks of the socket, made from what
 * comes in on it and its transport failures, with the heartbeat's ping as
 * the test query.
 *
 * @param socket The reconnecting websocket.
 * @param heartbeat Its heartbeat: the ping, its reply, and how often a check falls due.
 * @param timeoutMs How long the ping may go unanswered once sent, in ms.
 * @returns The running probe. Its owner ends it with `stop()`.
 */
export function createWebSocketConnectionProbeMachine<TOut, TIn>(
    socket: ReconnectingWebSocketSubject<TOut, TIn>,
    heartbeat: WebSocketHeartbeat<TOut, TIn>,
    timeoutMs: number
): ConnectionProbeMachine {
    return createConnectionProbeMachine({
        received$: socket.channel.received$,
        transportFailures$: socket.transportFailures$,
        testQuery: pingTestQuery(socket, heartbeat),
        intervalMs: heartbeat.intervalMs,
        timeoutMs,
    });
}

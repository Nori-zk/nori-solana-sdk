import { define, type StateUnion } from '@yaw-rx/ystate';
import { type TransportFailure } from './check2.js';

const noTransportFailure: TransportFailure | undefined = undefined;
const noCode: number | undefined = undefined;

/**
 * The checks of one probe, each one shown as it happens: a connection's, the
 * test endpoints', or the network's union of them. Checks run one at a time
 * from the probe's queue (`startProbeMachine`), whether the probe made them
 * due itself or `checkNow()` forced them.
 *
 * - `unknown`: no check has run yet.
 * - `checking`: a check started at `startedAt` and is running: a test query
 *   whose answer it waits for, or an outcome already known as it started
 *   (something came in on the connection since the last check, or the
 *   members' checks settled the union's). The transport failing fails it.
 *   A check started by the transport failing carries that failure
 *   (`transportFailure`), and it fails with it.
 * - `connected`: the last check passed, at `checkedAt`.
 * - `disconnected`: the last check failed, at `since`. `reason` says why it
 *   failed: the message the connection gave (a websocket's close reason, a
 *   JSON-RPC error's message), or ours when it gave none (the test query
 *   got no answer). `code` is the number the connection gave with it, such
 *   as a websocket's close code or a JSON-RPC error code, and is `undefined`
 *   when it gave none.
 * - Every check, made due or forced, passes through `checking`, from
 *   `unknown`, `connected` or `disconnected`.
 */
export const ConnectionProbeGraph = define({
    nodes: {
        unknown: {},
        checking: { startedAt: 0, transportFailure: noTransportFailure },
        connected: { checkedAt: 0 },
        disconnected: { since: 0, reason: '', code: noCode },
    },
    edges: {
        firstCheckStarted: { from: 'unknown', to: 'checking', on: 'checkDue.next' },
        checkPassed: { from: 'checking', to: 'connected', on: 'checkPassed.next' },
        checkFailed: { from: 'checking', to: 'disconnected', on: 'checkFailed.next' },
        checkStartedWhileConnected: { from: 'connected', to: 'checking', on: 'checkDue.next' },
        checkStartedWhileDisconnected: { from: 'disconnected', to: 'checking', on: 'checkDue.next' },
    },
});

/** A connection probe's state: a node of the graph and its data. */
export type ConnectionProbeState = StateUnion<typeof ConnectionProbeGraph.nodes>;

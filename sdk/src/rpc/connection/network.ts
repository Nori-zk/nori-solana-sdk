import { define, type StateUnion } from '@yaw-rx/ystate';

/**
 * Whether the device can reach the internet, in a browser or in Node.
 *
 * It tests nothing itself: the network's probe (`network.connectionProbe`)
 * does, the union of every configured connection's probe and the fallback
 * loop's (the test endpoints). If any connection is up, we are up. The
 * browser's `offline` event takes it offline at once.
 *
 * - `checking` waits for the probe's first check: passed, `online`; failed,
 *   `offline`.
 * - `online`: each check the probe passes is the `stillOnline` self-loop,
 *   carrying when it was checked. A check it fails, or the browser's
 *   `offline` event, is `wentOffline`.
 * - `offline` carries when it began, for the app's "you're offline"
 *   message, until a check the probe passes.
 * - `closed` ends the machine from any node and completes its streams.
 *
 * Both endpoint connectivity machines follow it: going `offline` pauses their
 * health checks instead of letting them fail and back off, and coming back
 * `online` checks every endpoint at once.
 */
export const NetworkGraph = define({
    nodes: {
        checking: {},
        online: { checkedAt: 0 },
        offline: { since: 0 },
        closed: {},
    },
    edges: {
        connectivityConfirmed: {
            from: 'checking',
            to: 'online',
            on: 'probePassed.next',
        },
        noConnectivity: {
            from: 'checking',
            to: 'offline',
            on: 'probeFailed.next',
        },
        stillOnline: {
            from: 'online',
            to: 'online',
            on: 'backgroundProbePassed.next',
        },
        wentOffline: {
            from: 'online',
            to: 'offline',
            on: 'connectivityLost.next',
        },
        cameOnline: {
            from: 'offline',
            to: 'online',
            on: 'connectivityRestored.next',
        },
        closedWhileChecking: {
            from: 'checking',
            to: 'closed',
            on: 'close.next',
        },
        closedWhileOnline: {
            from: 'online',
            to: 'closed',
            on: 'close.next',
        },
        closedWhileOffline: {
            from: 'offline',
            to: 'closed',
            on: 'close.next',
        },
    },
});

/** The network's state: a node of the graph and its data. */
export type NetworkState = StateUnion<typeof NetworkGraph.nodes>;

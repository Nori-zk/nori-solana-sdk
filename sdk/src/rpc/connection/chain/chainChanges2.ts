import { define, type StateUnion } from '@yaw-rx/ystate';
import { type SubscriptionTransport } from '../apiMethodTransportSupport2.js';

const noUnsupported: SubscriptionTransport[] = [];
const defaultTransport: SubscriptionTransport = 'websocket';
const noLastPolled: number | undefined = undefined;
const noLostOn: SubscriptionTransport | undefined = undefined;

/** What every live node carries: the changes counted so far, and the transports that refused to subscribe. */
const counted = { changes: 0, unsupported: noUnsupported };

/**
 * Whether a chain has changed, for the machines to read again: a new
 * position of the chain, or something a filter matches. Each change counts
 * one in `changes`; nothing else of what changed is kept.
 *
 * - `subscribed`: subscribed on `transport`, the first transport its API
 *   method's subscriptions go through (the connector's subscriptions order
 *   with the method's transport support applied) that is usable, has a seat
 *   for the subscription in its pool, and is not in `unsupported`. The node
 *   accepting the subscription sets `acknowledged` (`accepted`). Each push
 *   after it is a change (`pushed`), which the push carries; so is the node
 *   accepting it again on a new session (`accepted`), as a change may have
 *   fallen between the two sessions. Another transport becoming the first
 *   moves it there (`transportChanged`), and counts a change.
 * - The machine asks every transport's pool for a seat for its whole life.
 *   A transport whose pool gives the seat to another subscription is no
 *   longer one it can subscribe on (`transportLost`, to `polling`), and one
 *   whose pool gives it a seat is one again (`transportReady`).
 * - A transport that refuses the subscription (a wallet that cannot
 *   subscribe, a node refusing the filter) joins `unsupported`
 *   (`subscriptionRefused`). A subscription that ends any other way is lost
 *   (`subscriptionLost`): it polls, holding the transport in `lostOn`, and
 *   subscribes on it again only once it has been unusable and is usable
 *   again; another usable transport is subscribed on at once. The pools
 *   make a subscription again on each new session, so a session ending is
 *   not a loss.
 * - `polling`: no transport can subscribe; it polls through the chain's
 *   reads every interval, and waits in `polling` while the chain cannot
 *   serve a read. `lastPolled` is the last position polled; the first poll
 *   only sets it. A new position is a change, or with a filter, a new
 *   position holding what the filter matches.
 * - The machine follows the chain once subscribed and acknowledged, or once
 *   its first poll has read the latest position. Moving between subscribing
 *   and polling counts a change once it has, as a change may fall between
 *   the two.
 * - `pollFailed`: a poll failed; it polls again after the interval, or
 *   subscribes once a transport can.
 * - It starts `polling` with no `lastPolled`, and subscribes at once when a
 *   transport can.
 */
export const ChainChangesGraph = define({
    nodes: {
        subscribed: { ...counted, transport: defaultTransport, acknowledged: false },
        polling: {
            ...counted,
            lastPolled: noLastPolled,
            lostOn: noLostOn,
        },
        pollFailed: {
            ...counted,
            lastPolled: noLastPolled,
            lostOn: noLostOn,
            error: '',
        },
    },
    edges: {
        pushed: { from: 'subscribed', to: 'subscribed', on: 'pushes.next' },
        accepted: { from: 'subscribed', to: 'subscribed', on: 'acceptances.next' },
        subscriptionRefused: { from: 'subscribed', to: 'polling', on: 'pushes.error' },
        subscriptionLost: { from: 'subscribed', to: 'polling', on: 'pushes.complete' },
        transportChanged: { from: 'subscribed', to: 'subscribed', on: 'subscribable.next' },
        transportLost: { from: 'subscribed', to: 'polling', on: 'unsubscribable.next' },

        polled: { from: 'polling', to: 'polling', on: 'polls.next' },
        pollFailed: { from: 'polling', to: 'pollFailed', on: 'polls.error' },
        transportReady: { from: 'polling', to: 'subscribed', on: 'subscribable.next' },

        pollAgain: { from: 'pollFailed', to: 'polling', on: 'pollDue.next' },
        transportReadyAfterFailedPoll: { from: 'pollFailed', to: 'subscribed', on: 'subscribable.next' },
    },
});

/** The chain changes machine's state: a node of the graph and its data. */
export type ChainChangesState = StateUnion<typeof ChainChangesGraph.nodes>;

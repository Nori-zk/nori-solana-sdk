import { type RunningMachine } from '@yaw-rx/ystate';
import { filter, map, Observable, switchMap, take } from 'rxjs';
import { messageOf } from '../../../../utils/messageOf.js';
import { hasAtLeastStructure, isAnything, isOneOf, isString } from '../../../../utils/validation/index.js';
import {
    decodedPush,
    type PooledTransport,
    type PushDecode,
    type SeatedSubscriptionEvent,
    type SeatPriority,
    type SubscriptionEvent,
    SubscriptionRefusedError,
} from '../../../connection/transport/websocket/seatPool2.js';
import { blockOfPush } from '../../blockNumber.js';
import { type Eip1193EventProvider, LIMIT_EXCEEDED, requestErrorCode, USER_REJECTED_REQUEST } from '../../eip1193.js';

/** Thrown when a wallet does not serve `eth_subscribe`; subscriptions move to the next transport. */
export class WalletSubscriptionUnsupportedError extends SubscriptionRefusedError {
    constructor(readonly cause: unknown) {
        super(`The wallet does not serve eth_subscribe: ${messageOf(cause)}`, requestErrorCode(cause));
        this.name = 'WalletSubscriptionUnsupportedError';
    }
}

/** EIP-1193's "Unsupported Method", and JSON-RPC's "Method not found": the wallet does not serve the method. */
const UNSUPPORTED_METHOD_CODES: readonly number[] = [4200, -32601];

/**
 * EIP-1193's codes for a request the wallet did not refuse for good: the
 * user rejected it, the wallet wants the user to authorise the app first,
 * or the wallet is disconnected from the chain. The subscribe may work later.
 */
const NOT_REFUSED_CODES: readonly number[] = [USER_REJECTED_REQUEST, 4100, 4900, 4901];

/**
 * What a wallet's rejection of `eth_subscribe` is: not a refusal (the
 * subscribe may work later, and is made again), a refusal for too many
 * requests (`-32005`, a cut in the wallet's pool), the wallet not serving
 * `eth_subscribe` at all, or the wallet refusing this subscription (a filter
 * it will not serve).
 *
 * @param rejection What `eth_subscribe` was rejected with.
 * @returns The error the subscription ends with.
 */
function walletSubscribeFailure(rejection: unknown): unknown {
    const code = requestErrorCode(rejection);
    if (code !== undefined && NOT_REFUSED_CODES.includes(code)) return rejection;
    if (code === LIMIT_EXCEEDED) return new SubscriptionRefusedError(`The wallet refused eth_subscribe: ${messageOf(rejection)}`, code);
    if (code === undefined || UNSUPPORTED_METHOD_CODES.includes(code)) return new WalletSubscriptionUnsupportedError(rejection);
    return new SubscriptionRefusedError(`The wallet refused eth_subscribe: ${messageOf(rejection)}`, code);
}

/** A subscription's result as a wallet sends it: EIP-1193's `message` event of type `eth_subscription`. */
const subscriptionMessageSchema = {
    type: isOneOf(['eth_subscription']),
    data: { subscription: isString, result: isAnything },
};

/**
 * One `eth_subscribe` through the wallet's raw client (of EIP-1193 shape), for as long as
 * it is subscribed: the wallet answering with the subscription's id is its
 * acknowledgement, and the subscription's results arrive as the raw client's
 * `message` events. Unsubscribing sends `eth_unsubscribe` through the same
 * raw client.
 *
 * @param rawClient The wallet's raw client.
 * @param params `eth_subscribe`'s params, e.g. `['newHeads']`.
 * @param decodePush How the subscription reads its pushes; a push of no shape it knows is dropped with a warning.
 * @returns The acknowledgement, then each result as `decodePush` reads it.
 * @throws WalletSubscriptionUnsupportedError (as an error notification) When the wallet does not serve `eth_subscribe`.
 * @throws SubscriptionRefusedError (as an error notification) When the wallet refuses this subscription, or refuses it
 *   for too many requests (`-32005`).
 * @throws The rejection itself (as an error notification) When the wallet did not refuse it for good: the user
 *   rejected it, the app is not authorised yet, or the wallet is disconnected.
 */
export function walletSubscriptionEvents$<TPush>(
    rawClient: Eip1193EventProvider,
    params: unknown[],
    decodePush: PushDecode<TPush>
): Observable<SubscriptionEvent<TPush>> {
    return new Observable<SubscriptionEvent<TPush>>((subscriber) => {
        let subscriptionId: string | undefined;
        let unsubscribed = false;
        const onMessage = (message: unknown) => {
            if (!hasAtLeastStructure(message, subscriptionMessageSchema) || message.data.subscription !== subscriptionId) return;
            const push = decodedPush(message.data.result, decodePush, 'A wallet');
            if (push !== undefined) subscriber.next({ kind: 'notification', result: push });
        };
        rawClient.on?.('message', onMessage);
        rawClient
            .request({ method: 'eth_subscribe', params })
            .then((id) => {
                subscriptionId = String(id);
                if (unsubscribed)
                    void rawClient
                        .request({ method: 'eth_unsubscribe', params: [subscriptionId] })
                        .catch((): undefined => undefined);
                else subscriber.next({ kind: 'acknowledged' });
            })
            .catch((rejection: unknown) => subscriber.error(walletSubscribeFailure(rejection)));
        return () => {
            unsubscribed = true;
            rawClient.removeListener?.('message', onMessage);
            if (subscriptionId !== undefined)
                void rawClient
                    .request({ method: 'eth_unsubscribe', params: [subscriptionId] })
                    .catch((): undefined => undefined);
        };
    });
}

/**
 * One `eth_subscribe` through the wallet's raw client (of EIP-1193 shape), as
 * `walletSubscriptionEvents$` makes it: its results only.
 *
 * @param rawClient The wallet's raw client.
 * @param params `eth_subscribe`'s params, e.g. `['newHeads']`.
 * @param decodePush How a result as the wallet sent it becomes the push the subscription is for.
 * @returns The subscription's results; one of no shape `decodePush` knows is dropped with a warning.
 * @throws As `walletSubscriptionEvents$`.
 */
export function walletSubscription$<TPush>(
    rawClient: Eip1193EventProvider,
    params: unknown[],
    decodePush: PushDecode<TPush>
): Observable<TPush> {
    return walletSubscriptionEvents$(rawClient, params, decodePush).pipe(
        filter((event) => event.kind === 'notification'),
        map(({ result }) => result)
    );
}

/** One subscription through a wallet: `eth_subscribe`'s params, and the machine whose turns its requests take. */
export type WalletSubscription = { params: unknown[]; tenantMachine: RunningMachine };

/** A wallet's subscriptions, each through the wallet's pool. */
export interface WalletSubscriptions {
    /**
     * One `eth_subscribe` through the wallet: `hasSeat` or `noSeat` as that changes, and while it has a seat,
     * `acknowledged` each time the wallet accepts it and each result, as `decodePush` reads it. It carries on while the
     * wallet stops and starts serving; it errors when the wallet refuses it.
     */
    subscription$<TPush>(params: unknown[], decodePush: PushDecode<TPush>, priority: SeatPriority): Observable<SeatedSubscriptionEvent<TPush>>;
}

/** The wallet a pool's subscriptions go through: the wallet in use's raw client for a tenant machine, its requests on that machine's turns. */
export interface WalletChannel {
    rawClient$(tenantMachine: RunningMachine): Observable<Eip1193EventProvider>;
}

/**
 * What a wallet gives for its subscriptions to go through its pool. Its
 * raw client is its subscriptions; one subscription on one session is
 * `walletSubscriptionEvents$` through the raw client of the machine that
 * asked, so its `eth_unsubscribe` goes to the same raw client. A wallet
 * refuses a subscribe for too many requests with EIP-1474's `-32005`. No
 * wallet is known to close or send a message for too many subscriptions or
 * pushes. Its channel receives no messages of its own (`never`): a push comes
 * to the subscription it is for.
 */
export const walletSubscriptionTransport: PooledTransport<WalletChannel, never, WalletSubscriptions, WalletSubscription> = {
    createRawClient: (_wallet, subscribe$, tenantMachine) => ({
        subscription$: (params, decodePush, priority) => subscribe$({ params, tenantMachine }, decodePush, priority),
    }),
    subscriptionOnSession$: (wallet, _sessionNumber, { params, tenantMachine }, decodePush) =>
        wallet.rawClient$(tenantMachine).pipe(
            take(1),
            switchMap((rawClient) => walletSubscriptionEvents$(rawClient, params, decodePush))
        ),
    closeIndicatesTooManySubscriptions: () => false,
    refusalIndicatesTooManySubscriptions: (refusal: unknown) =>
        refusal instanceof SubscriptionRefusedError && refusal.code === LIMIT_EXCEEDED,
    closeIndicatesTooManyPushes: () => false,
    messageIndicatesTooManyPushes: () => false,
    pushPosition: blockOfPush,
};

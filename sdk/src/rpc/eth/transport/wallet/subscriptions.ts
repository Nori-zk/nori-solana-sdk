import { type RunningMachine } from '@yaw-rx/ystate';
import { defer, filter, map, Observable, throwError } from 'rxjs';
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
} from '../../../connection/transport/websocket/seatPool.js';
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
 * One `eth_subscribe` through a wallet's EIP-1193 provider, for as long as
 * it is subscribed: the wallet answering with the subscription's id is its
 * acknowledgement, and the subscription's results arrive as the provider's
 * `message` events. Unsubscribing sends `eth_unsubscribe` through the same
 * provider.
 *
 * @param provider The wallet's provider.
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
    provider: Eip1193EventProvider,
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
        provider.on?.('message', onMessage);
        provider
            .request({ method: 'eth_subscribe', params })
            .then((id) => {
                subscriptionId = String(id);
                if (unsubscribed)
                    void provider
                        .request({ method: 'eth_unsubscribe', params: [subscriptionId] })
                        .catch((): undefined => undefined);
                else subscriber.next({ kind: 'acknowledged' });
            })
            .catch((rejection: unknown) => subscriber.error(walletSubscribeFailure(rejection)));
        return () => {
            unsubscribed = true;
            provider.removeListener?.('message', onMessage);
            if (subscriptionId !== undefined)
                void provider
                    .request({ method: 'eth_unsubscribe', params: [subscriptionId] })
                    .catch((): undefined => undefined);
        };
    });
}

/**
 * One `eth_subscribe` through a wallet's EIP-1193 provider, as
 * `walletSubscriptionEvents$` makes it: its results only.
 *
 * @param provider The wallet's provider.
 * @param params `eth_subscribe`'s params, e.g. `['newHeads']`.
 * @param decodePush How a result as the wallet sent it becomes the push the subscription is for.
 * @returns The subscription's results; one of no shape `decodePush` knows is dropped with a warning.
 * @throws As `walletSubscriptionEvents$`.
 */
export function walletSubscription$<TPush>(
    provider: Eip1193EventProvider,
    params: unknown[],
    decodePush: PushDecode<TPush>
): Observable<TPush> {
    return walletSubscriptionEvents$(provider, params, decodePush).pipe(
        filter((event) => event.kind === 'notification'),
        map(({ result }) => result)
    );
}

/** One subscription through a wallet: `eth_subscribe`'s params, and the machine whose turns its requests take. */
export type WalletSubscription = { params: unknown[]; machine: RunningMachine };

/** A wallet's subscriptions, each through the wallet's pool. */
export interface WalletSubscriptions {
    /**
     * One `eth_subscribe` through the wallet: `hasSeat` or `noSeat` as that changes, and while it has a seat,
     * `acknowledged` each time the wallet accepts it and each result, as `decodePush` reads it. It carries on while the
     * wallet stops and starts serving; it errors when the wallet refuses it.
     */
    subscription$<TPush>(params: unknown[], decodePush: PushDecode<TPush>, priority: SeatPriority): Observable<SeatedSubscriptionEvent<TPush>>;
}

/** The wallet a pool's subscriptions go through: the chosen wallet's provider for a machine, its requests on that machine's turns. */
export interface WalletChannel {
    providerOf(machine: RunningMachine): Eip1193EventProvider | undefined;
}

/**
 * What a wallet gives for its subscriptions to go through its pool. Its
 * client is its subscriptions; one subscription on one session is
 * `walletSubscriptionEvents$` through the provider of the machine that
 * asked, so its `eth_unsubscribe` goes to the same provider. A wallet
 * refuses a subscribe for too many requests with EIP-1474's `-32005`. No
 * wallet is known to close or send a message for too many subscriptions or
 * pushes. Its channel receives no messages of its own (`never`): a push comes
 * to the subscription it is for.
 */
export const walletSubscriptionTransport: PooledTransport<WalletChannel, never, WalletSubscriptions, WalletSubscription> = {
    clientOn: (_wallet, _uuid, subscribe$, machine) => ({
        subscription$: (params, decodePush, priority) => subscribe$({ params, machine }, decodePush, priority),
    }),
    subscriptionOnSession$: (wallet, _sessionNumber, { params, machine }, decodePush) =>
        defer(() => {
            const provider = wallet.providerOf(machine);
            return provider === undefined
                ? throwError(() => new Error('No wallet is chosen.'))
                : walletSubscriptionEvents$(provider, params, decodePush);
        }),
    closeIndicatesTooManySubscriptions: () => false,
    refusalIndicatesTooManySubscriptions: (refusal: unknown) =>
        refusal instanceof SubscriptionRefusedError && refusal.code === LIMIT_EXCEEDED,
    closeIndicatesTooManyPushes: () => false,
    messageIndicatesTooManyPushes: () => false,
    positionOfPush: blockOfPush,
};

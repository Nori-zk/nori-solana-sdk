import { type Address, type Commitment, type Signature } from '@solana/kit';
import { distinctUntilChanged, isObservable, map, type Observable, of, switchMap, take } from 'rxjs';
import { type ApiMethodTransportSupport } from '../connection/apiMethodTransportSupport.js';
import { startChainChangesMachine } from '../connection/chain/chainChanges.impl.js';
import { forSolana$, type Solana, solanaCallsUsable$, solanaSubscriptionsOf, solanaTransportsFor } from '../connection/connections.js';
import { type JsonRpcSubscription } from '../connection/transport/websocket/jsonRpc.js';
import { type SeatedSubscriptionEvent } from '../connection/transport/websocket/seatPool.js';
import { finalizedSlot$, newestTransactionSlot$ } from './slots.js';

/**
 * What counts as a change on Solana, besides every new finalized root:
 *
 * - `mentions`: a finalized transaction that mentions an address, such as
 *   one that calls a program (`logsSubscribe`);
 * - `account`: an account's finalized state changing (`accountSubscribe`);
 *   the address may arrive later, as a program address does;
 * - `signature`: a transaction reaching a commitment (`signatureSubscribe`);
 *   the signature may arrive later, as a sent transaction's does.
 */
export type SolanaWatch =
    | { mentions: Address }
    | { account: Address | Observable<Address> }
    | { signature: Signature | Observable<Signature>; commitment: Commitment };

/**
 * The subscription that pushes the watched changes on Solana's websocket,
 * through its pool: whether it has a seat, its acknowledgement each time it
 * is made, then each push.
 *
 * @param subscribe$ A subscription on the websocket through its pool, on the machine's behalf.
 * @param watch What counts as a change; every new root when omitted.
 * @returns The subscription.
 */
function pushes$(
    subscribe$: <T>(subscription: JsonRpcSubscription) => Observable<SeatedSubscriptionEvent<T>>,
    watch: SolanaWatch | undefined
): Observable<SeatedSubscriptionEvent<unknown>> {
    if (watch === undefined)
        // Every node serves `slotSubscribe` (not every one `rootSubscribe`); each slot is pushed with
        // the root, and a push is a change only when the root moved.
        return subscribe$<{ root: number }>({ subscribeMethod: 'slotSubscribe', params: [], unsubscribeMethod: 'slotUnsubscribe' }).pipe(
            distinctUntilChanged(
                (previous, push) =>
                    previous.kind === 'received' && push.kind === 'received' && previous.event.root === push.event.root
            )
        );
    if ('mentions' in watch)
        return subscribe$({
            subscribeMethod: 'logsSubscribe',
            params: [{ mentions: [watch.mentions] }, { commitment: 'finalized' }],
            unsubscribeMethod: 'logsUnsubscribe',
        });
    if ('signature' in watch) {
        const { commitment } = watch;
        const signature$ = isObservable(watch.signature) ? watch.signature : of(watch.signature);
        return signature$.pipe(
            switchMap((signature) =>
                subscribe$({
                    subscribeMethod: 'signatureSubscribe',
                    params: [signature, { commitment }],
                    unsubscribeMethod: 'signatureUnsubscribe',
                })
            )
        );
    }
    const address$ = isObservable(watch.account) ? watch.account : of(watch.account);
    return address$.pipe(
        switchMap((address) =>
            subscribe$({
                subscribeMethod: 'accountSubscribe',
                params: [address, { encoding: 'base64', commitment: 'finalized' }],
                unsubscribeMethod: 'accountUnsubscribe',
            })
        )
    );
}

/**
 * The address whose transactions a poll reads for a watch: the mentioned
 * address, or the account; none for every root or a signature, which a new
 * slot stands for.
 *
 * @param watch What counts as a change.
 * @returns The address, once; or `undefined`.
 */
function polledAddress$(watch: SolanaWatch | undefined): Observable<Address> | undefined {
    if (watch === undefined || 'signature' in watch) return undefined;
    if ('mentions' in watch) return of(watch.mentions);
    return isObservable(watch.account) ? watch.account : of(watch.account);
}

/**
 * Starts following whether Solana changes, as the chain changes graph
 * (`ChainChangesGraph`) describes: subscribed on Solana's websocket while it
 * serves, else polling through its RPC. Without a watch, every new
 * finalized root is a change; with one, what it names (`SolanaWatch`). A
 * poll compares the latest finalized slot with the last one polled, and for
 * an address, the slot of its newest finalized transaction: a transaction
 * that only reads an account counts while polling.
 *
 * The subscription goes through the pool of the URL Solana's websocket
 * connects to, with the seat the API method's transport support asks for;
 * while it has no seat, the machine polls.
 *
 * @param solana The Solana chain.
 * @param watch What counts as a change; every new root when omitted.
 * @param transportSupport The API method's transport support (default: any transport).
 * @returns The running machine; `changes` counts the changes. Its control:
 *   - `close()`: moves the machine to `closed`.
 * @throws As `providedSubscriptionTransports` and `providedSupportedTransportsInConfigurersOrder`, when the support
 *   rules out what Solana can serve.
 */
export function createSolanaChangesMachine(solana: Solana, watch?: SolanaWatch, transportSupport: ApiMethodTransportSupport = 'any') {
    // Refused here, on construction, when the support rules out what Solana can serve.
    const { subscribes, subscribable$, seatedSubscription$, pollIntervalMs } = solanaSubscriptionsOf(solana, transportSupport);
    solanaTransportsFor(solana, transportSupport);
    const address$ = polledAddress$(watch);
    return startChainChangesMachine({
        subscribable$: subscribable$.pipe(map((open) => (open ? ['websocket' as const] : []))),
        // The websocket's pool is asked for a seat only when the support lets the trigger subscribe there.
        seatedOn: (started$): Partial<Record<'websocket', Observable<SeatedSubscriptionEvent<unknown>>>> =>
            subscribes
                ? {
                      websocket: started$.pipe(
                          take(1),
                          switchMap((machine) =>
                              pushes$(<T>(subscription: JsonRpcSubscription) => seatedSubscription$<T>(subscription, machine), watch)
                          )
                      ),
                  }
                : {},
        poll$: (lastSlot, machine) =>
            forSolana$(solana, machine, (rpc) => finalizedSlot$(rpc)).pipe(
                switchMap((latest) => {
                    if (lastSlot === undefined) return of({ lastPolled: latest, changed: false });
                    if (latest <= lastSlot) return of(undefined);
                    if (address$ === undefined) return of({ lastPolled: latest, changed: true });
                    return address$.pipe(
                        switchMap((address) =>
                            forSolana$(solana, machine, (rpc) => newestTransactionSlot$(rpc, address))
                        ),
                        map((slot) => ({ lastPolled: latest, changed: slot !== undefined && slot > lastSlot }))
                    );
                })
            ),
        callsUsable$: solanaCallsUsable$(solana),
        pollIntervalMs,
    });
}

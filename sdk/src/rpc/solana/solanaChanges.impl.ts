import {
    type AccountInfoBase,
    type AccountInfoWithBase64EncodedData,
    type Address,
    type Commitment,
    type GetSignaturesForAddressApi,
    type GetSignatureStatusesApi,
    type LogsNotificationsApi,
    type Signature,
    type SlotNotificationsApi,
    type SolanaRpcResponse,
    type TransactionError,
} from '@solana/kit';
import { distinctUntilChanged, isObservable, map, type Observable, of, switchMap, take } from 'rxjs';
import { type ApiMethodTransportSupport, providedTransportsFor } from '../connection/apiMethodTransportSupport.js';
import { type ChainChanges, type Poll, startChainChangesMachine } from '../connection/chain/chainChanges.impl.js';
import { positionReached$ } from '../../chains/chainClock.impl.js';
import { type ChainConnections, forSolana$, solanaCallsUsable$, solanaSubscriptionsOf } from '../connection/connections.js';
import { type JsonRpcSubscription } from '../connection/transport/websocket/jsonRpc.js';
import { type SeatedSubscriptionEvent } from '../connection/transport/websocket/seatPool.js';
import { finalizedSlot$ } from './slots.js';
import { solanaRpcRead$ } from './solanaRpcRead.js';
import { type SolanaRpc } from './transport/http.js';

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

/** A slot that `slotSubscribe` pushes, with the root, as kit types it. */
export type SolanaSlotPush = ReturnType<SlotNotificationsApi['slotNotifications']>;

/** A finalized transaction's logs that `logsSubscribe` pushes for a mentioned address, as kit types it. */
export type SolanaLogsPush = ReturnType<LogsNotificationsApi['logsNotifications']>;

/**
 * A transaction reaching the commitment that `signatureSubscribe` pushes,
 * for a subscription that does not ask to hear of its receipt: its error, or
 * `null` when it succeeded.
 */
export type SolanaSignaturePush = SolanaRpcResponse<Readonly<{ err: TransactionError | null }>>;

/** An account's finalized state that `accountSubscribe` pushes in base64, as kit types it. */
export type SolanaAccountPush = SolanaRpcResponse<AccountInfoBase & AccountInfoWithBase64EncodedData>;

/** What a Solana watch's subscription pushes: each slot without a watch, else what the watch names. */
export type SolanaPush = SolanaSlotPush | SolanaLogsPush | SolanaSignaturePush | SolanaAccountPush;

/** A finalized transaction mentioning an address, as `getSignaturesForAddress` returns it, as kit types it. */
export type SolanaSignatureInfo = ReturnType<GetSignaturesForAddressApi['getSignaturesForAddress']>[number];

/** A transaction's status, as `getSignatureStatuses` returns it for a signature the node knows, as kit types it. */
export type SolanaSignatureStatus = NonNullable<ReturnType<GetSignatureStatusesApi['getSignatureStatuses']>['value'][number]>;

/**
 * What a Solana watch's poll reads: the latest finalized slot without a watch, the account, the transactions
 * mentioning the address, or the signature's status.
 */
export type SolanaPolled = number | SolanaAccountPush | SolanaSignatureInfo | SolanaSignatureStatus;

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
): Observable<SeatedSubscriptionEvent<SolanaPush>> {
    if (watch === undefined)
        // Every node serves `slotSubscribe` (not every one `rootSubscribe`); each slot is pushed with
        // the root, and a push is a change only when the root moved.
        return subscribe$<SolanaSlotPush>({ subscribeMethod: 'slotSubscribe', params: [], unsubscribeMethod: 'slotUnsubscribe' }).pipe(
            distinctUntilChanged(
                (previous, push) =>
                    previous.kind === 'received' && push.kind === 'received' && previous.event.root === push.event.root
            )
        );
    if ('mentions' in watch)
        return subscribe$<SolanaLogsPush>({
            subscribeMethod: 'logsSubscribe',
            params: [{ mentions: [watch.mentions] }, { commitment: 'finalized' }],
            unsubscribeMethod: 'logsUnsubscribe',
        });
    if ('signature' in watch) {
        const { commitment } = watch;
        const signature$ = isObservable(watch.signature) ? watch.signature : of(watch.signature);
        return signature$.pipe(
            switchMap((signature) =>
                subscribe$<SolanaSignaturePush>({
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
            subscribe$<SolanaAccountPush>({
                subscribeMethod: 'accountSubscribe',
                params: [address, { encoding: 'base64', commitment: 'finalized' }],
                unsubscribeMethod: 'accountUnsubscribe',
            })
        )
    );
}

/**
 * The one request a poll makes for what a watch names, which is the data: the
 * latest finalized slot without a watch, the newest finalized transactions
 * mentioning the address, the account, or the signature's status.
 *
 * @param rpc The Solana RPC the poll goes through.
 * @param watch What counts as a change; every new root when omitted.
 * @returns What the request returned, once.
 */
function watchedData$(rpc: SolanaRpc, watch: SolanaWatch | undefined): Observable<readonly SolanaPolled[]> {
    if (watch === undefined) return finalizedSlot$(rpc).pipe(map((slot) => [slot]));
    if ('mentions' in watch)
        return solanaRpcRead$(
            (abortSignal) =>
                rpc.getSignaturesForAddress(watch.mentions, { commitment: 'finalized' }).send({ abortSignal }),
            `Reading the transactions mentioning ${watch.mentions} failed.`
        );
    if ('signature' in watch) {
        const signature$ = isObservable(watch.signature) ? watch.signature : of(watch.signature);
        return signature$.pipe(
            take(1),
            switchMap((signature) =>
                solanaRpcRead$(
                    (abortSignal) => rpc.getSignatureStatuses([signature]).send({ abortSignal }),
                    `Reading the status of ${signature} failed.`
                )
            ),
            map(({ value: [status] }) => (status === null || status === undefined ? [] : [status]))
        );
    }
    const address$ = isObservable(watch.account) ? watch.account : of(watch.account);
    return address$.pipe(
        take(1),
        switchMap((address) =>
            solanaRpcRead$(
                (abortSignal) =>
                    rpc.getAccountInfo(address, { encoding: 'base64', commitment: 'finalized' }).send({ abortSignal }),
                `Reading the account ${address} failed.`
            )
        ),
        map(({ context, value }) => (value === null ? [] : [{ context, value }]))
    );
}

/**
 * Starts following whether Solana changes, as the chain changes graph
 * (`ChainChangesGraph`) describes: subscribed on Solana's websocket while it
 * serves, else polling through its RPC. Without a watch, every new
 * finalized root is a change; with one, what it names (`SolanaWatch`). A
 * poll takes the slot the Solana clock says the chain is at, with no request;
 * when it is newer than the last one polled, it makes one request for what the
 * watch names, as it is now, and
 * hands out everything that came back on `latest$`: the newest transactions
 * mentioning the address, the account, or the signature's status. While the
 * connection is down nothing is
 * polled, so the slots that pass meanwhile are left as a gap, as they are
 * while a subscription is down.
 *
 * The subscription goes through the pool of the URL Solana's websocket
 * connects to, with the seat the API method's transport support asks for;
 * while it has no seat, the machine polls.
 *
 * Its pushes are what the watch's subscription pushes: each slot without a
 * watch (`SolanaSlotPush`), a mentioned address's logs (`SolanaLogsPush`),
 * the account (`SolanaAccountPush`), or the signature reaching its commitment
 * (`SolanaSignaturePush`).
 *
 * @param solana The Solana chain.
 * @param watch What counts as a change; every new root when omitted.
 * @param transportSupport The API method's transport support (default: any transport).
 * @returns The running machine; `changes` counts the changes. Its control:
 *   - `stop()`: stops the machine and its seat requests.
 * @throws As `providedSubscriptionTransports` and `providedSupportedTransportsInConfigurersOrder`, when the support
 *   rules out what Solana can serve.
 */
export function createSolanaChangesMachine(
    solana: ChainConnections['solana'],
    watch: Extract<SolanaWatch, { mentions: unknown }>,
    transportSupport?: ApiMethodTransportSupport
): ChainChanges<SolanaLogsPush, SolanaSignatureInfo>;
export function createSolanaChangesMachine(
    solana: ChainConnections['solana'],
    watch: Extract<SolanaWatch, { account: unknown }>,
    transportSupport?: ApiMethodTransportSupport
): ChainChanges<SolanaAccountPush, SolanaAccountPush>;
export function createSolanaChangesMachine(
    solana: ChainConnections['solana'],
    watch: Extract<SolanaWatch, { signature: unknown }>,
    transportSupport?: ApiMethodTransportSupport
): ChainChanges<SolanaSignaturePush, SolanaSignatureStatus>;
// Every new root: called without a watch. With `strictNullChecks` off, an `undefined` watch matches the overloads above.
export function createSolanaChangesMachine(solana: ChainConnections['solana']): ChainChanges<SolanaSlotPush, number>;
export function createSolanaChangesMachine(
    solana: ChainConnections['solana'],
    watch?: SolanaWatch,
    transportSupport: ApiMethodTransportSupport = 'any'
): ChainChanges<SolanaPush, SolanaPolled> {
    // Refused here, on construction, when the support rules out what Solana can serve. A machine that subscribes on
    // the websocket follows Solana without reads, so its polls are checked only when it cannot subscribe; without
    // http it waits in `polling` while the websocket does not serve.
    const { subscribes, subscribable$, seatedSubscription$, pollIntervalMs } = solanaSubscriptionsOf(solana, transportSupport);
    if (!subscribes) providedTransportsFor(transportSupport, solana.configuredTransports, 'calls');
    return startChainChangesMachine({
        subscribable$: subscribable$.pipe(map((open) => (open ? ['websocket' as const] : []))),
        // The websocket's pool is asked for a seat only when the support lets the trigger subscribe there.
        seatedOn: (started$): Partial<Record<'websocket', Observable<SeatedSubscriptionEvent<SolanaPush>>>> =>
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
        // The slot comes from the clock, with no request, so a poll's one request is the data itself. What the watch
        // names is read as it is now, never from the last slot read, so a gap while the connection was down stays a gap.
        poll$: (lastSlot, machine): Observable<Poll<SolanaPolled> | undefined> =>
            solana.clock$.pipe(
                take(1),
                switchMap((clock) => positionReached$(clock)),
                switchMap((latest) => {
                    if (lastSlot !== undefined && latest <= lastSlot) return of(undefined);
                    return forSolana$(solana, machine, (rpc) => watchedData$(rpc, watch)).pipe(
                        map((polled) => ({ lastPolled: latest, changed: polled.length > 0, polled }))
                    );
                })
            ),
        callsUsable$: solanaCallsUsable$(solana),
        pollIntervalMs,
    });
}

import {
    type AccountInfoBase,
    type AccountInfoWithBase64EncodedData,
    type Address,
    type Commitment,
    type GetSignaturesForAddressApi,
    type GetSignatureStatusesApi,
    type Signature,
    type SlotNotificationsApi,
    type SolanaRpcResponse,
} from '@solana/kit';
import { type RunningMachine } from '@yaw-rx/ystate';
import { distinctUntilChanged, isObservable, map, type Observable, of, switchMap, take } from 'rxjs';
import { type ChainClock, positionReached$ } from '../../chains/chainClock.impl2.js';
import {
    type ApiMethodTransportSupport,
    subscriptionSeatPriority,
    type SubscriptionTransport,
} from '../connection/apiMethodTransportSupport2.js';
import { type ChainChanges, type Poll, startChainChangesMachine } from '../connection/chain/chainChanges.impl2.js';
import { type ConnectorWithReads } from '../connection/connections2.js';
import { type JsonRpcSubscription } from '../connection/transport/websocket/jsonRpc2.js';
import { type PushDecode, type SeatedSubscriptionEvent, type SeatPriority } from '../connection/transport/websocket/seatPool2.js';
import { decodeSlotPush } from './pushes.js';
import {
    decodeAccountPush,
    decodeLogsPush,
    decodeSignaturePush,
    type SolanaAccountPush,
    type SolanaLogsPush,
    type SolanaSignaturePush,
} from './pushes2.js';
import { finalizedSlot$ } from './slots.js';
import { type SolanaReadClients, type SolanaReadKind } from './solanaConnector2.js';
import { solanaRpcRead$ } from './solanaRpcRead.js';
import { type SolanaRpc } from './transport/http2.js';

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

/** What a Solana watch's subscription pushes: each slot without a watch, else what the watch names. */
export type SolanaPush = SolanaSlotPush | SolanaLogsPush | SolanaSignaturePush | SolanaAccountPush;

/** A finalized transaction mentioning an address, as `getSignaturesForAddress` returns it, as kit types it. */
export type SolanaSignatureInfo = ReturnType<GetSignaturesForAddressApi['getSignaturesForAddress']>[number];

/** A transaction's status, as `getSignatureStatuses` returns it for a signature the node knows, as kit types it. */
export type SolanaSignatureStatus = NonNullable<ReturnType<GetSignatureStatusesApi['getSignatureStatuses']>['value'][number]>;

/** An account's finalized state that `getAccountInfo` reads in base64, as kit types it. */
export type SolanaAccountInfo = SolanaRpcResponse<AccountInfoBase & AccountInfoWithBase64EncodedData>;

/**
 * What a Solana watch's poll reads: the latest finalized slot without a watch, the account, the transactions
 * mentioning the address, or the signature's status.
 */
export type SolanaPolled = number | SolanaAccountInfo | SolanaSignatureInfo | SolanaSignatureStatus;

/** The kinds of request a Solana changes machine's transport support names: its reads, and its subscriptions. */
type SolanaChangesKind = SolanaReadKind | 'subscriptions';

/** The transports a Solana changes machine's transport support names: its http, and its websocket. */
type SolanaChangesTransport = 'http' | 'websocket';

/** What Solana's changes machines are made from: the connector's reads, its clock and its websocket's subscriptions. */
export interface SolanaChangesSources {
    /** The connector's reads, which polls go through. */
    reads: ConnectorWithReads<SolanaReadKind, SolanaReadClients, 'http'>;
    /** The connector's clock, which says which slot a poll reads at. */
    clock$: Observable<ChainClock>;
    /** The transports a trigger subscribes through for an API method's transport support: the websocket, when given. */
    subscriptionTransports: (support: ApiMethodTransportSupport<SolanaChangesKind, SolanaChangesTransport>) => SubscriptionTransport[];
    /** The transports of a list whose machine is usable, in that order, as it changes. */
    usableInOrder$: (inOrder: SubscriptionTransport[]) => Observable<SubscriptionTransport[]>;
    /**
     * One subscription on the websocket, through the pool of the URL it connects to on the tenant machine's behalf:
     * whether it has a seat, the node accepting it each time it is made, then each push, as `decodePush` reads it.
     */
    seatedSubscription$: <TPush>(
        subscription: JsonRpcSubscription,
        decodePush: PushDecode<TPush>,
        priority: SeatPriority,
        tenantMachine: RunningMachine
    ) => Observable<SeatedSubscriptionEvent<TPush>>;
    /** How often a changes machine polls while the websocket cannot subscribe. */
    pollIntervalMs: number;
}

/**
 * Solana's changes: one running chain changes machine per watch, which its caller owns and stops. Without a watch,
 * every new finalized root; with one, what it names (`SolanaWatch`).
 */
export interface SolanaChanges {
    (): ChainChanges<SolanaSlotPush, number>;
    (
        watch: Extract<SolanaWatch, { mentions: unknown }>,
        support?: ApiMethodTransportSupport<SolanaChangesKind, SolanaChangesTransport>
    ): ChainChanges<SolanaLogsPush, SolanaSignatureInfo>;
    (
        watch: Extract<SolanaWatch, { account: unknown }>,
        support?: ApiMethodTransportSupport<SolanaChangesKind, SolanaChangesTransport>
    ): ChainChanges<SolanaAccountPush, SolanaAccountInfo>;
    (
        watch: Extract<SolanaWatch, { signature: unknown }>,
        support?: ApiMethodTransportSupport<SolanaChangesKind, SolanaChangesTransport>
    ): ChainChanges<SolanaSignaturePush, SolanaSignatureStatus>;
}

/**
 * The one request a poll makes for what a watch names, which is the data: the
 * latest finalized slot without a watch, the newest finalized transactions
 * mentioning the address, the account, or the signature's status.
 *
 * @param client The Solana client the poll goes through.
 * @param watch What counts as a change; every new root when omitted.
 * @returns What the request returned, once.
 */
function watchedData$(client: SolanaRpc, watch: SolanaWatch | undefined): Observable<readonly SolanaPolled[]> {
    if (watch === undefined) return finalizedSlot$(client).pipe(map((slot) => [slot]));
    if ('mentions' in watch)
        return solanaRpcRead$(
            (abortSignal) => client.getSignaturesForAddress(watch.mentions, { commitment: 'finalized' }).send({ abortSignal }),
            `Reading the transactions mentioning ${watch.mentions} failed.`
        );
    if ('signature' in watch) {
        const signature$ = isObservable(watch.signature) ? watch.signature : of(watch.signature);
        return signature$.pipe(
            take(1),
            switchMap((signature) =>
                solanaRpcRead$(
                    (abortSignal) => client.getSignatureStatuses([signature]).send({ abortSignal }),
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
                (abortSignal) => client.getAccountInfo(address, { encoding: 'base64', commitment: 'finalized' }).send({ abortSignal }),
                `Reading the account ${address} failed.`
            )
        ),
        map(({ context, value }) => (value === null ? [] : [{ context, value }]))
    );
}

/**
 * Solana's changes over its connector, as the chain changes graph (`ChainChangesGraph`) describes: subscribed on
 * Solana's websocket while it serves, else polling through its reads. Without a watch, every new finalized root is a
 * change; with one, what it names (`SolanaWatch`). A poll takes the slot the Solana clock says the chain is at, with
 * no request; when it is newer than the last one polled, it makes one request for what the watch names, as it is
 * now, and hands out everything that came back on `polled$`: the newest transactions mentioning the address, the
 * account, or the signature's status. While the connection is down nothing is polled, so the slots that pass
 * meanwhile are left as a gap, as they are while a subscription is down.
 *
 * Its pushes, on `pushed$`, are what the watch's subscription pushes: each slot without a watch (`SolanaSlotPush`), a
 * mentioned address's logs (`SolanaLogsPush`), the account (`SolanaAccountPush`), or the signature reaching its
 * commitment (`SolanaSignaturePush`).
 *
 * @param sources The connector's reads, clock and websocket subscriptions.
 * @returns The changes: a running chain changes machine per watch; `changes` counts the changes. Its control:
 *   - `stop()`: stops the machine and its seat requests.
 */
export function solanaChanges(sources: SolanaChangesSources): SolanaChanges {
    const { reads, clock$, pollIntervalMs } = sources;

    /**
     * The subscription that pushes the watched changes on Solana's websocket, through its pool: whether it has a
     * seat, its acknowledgement each time it is made, then each push.
     *
     * @param machine The running machine, on whose behalf it asks.
     * @param priority The seat it asks for.
     * @param watch What counts as a change; every new root when omitted.
     * @returns The subscription.
     */
    const pushes$ = (machine: RunningMachine, priority: SeatPriority, watch: SolanaWatch | undefined): Observable<SeatedSubscriptionEvent<SolanaPush>> => {
        if (watch === undefined)
            // Every node serves `slotSubscribe` (not every one `rootSubscribe`); each slot is pushed with
            // the root, and a push is a change only when the root moved.
            return sources
                .seatedSubscription$({ subscribeMethod: 'slotSubscribe', params: [], unsubscribeMethod: 'slotUnsubscribe' }, decodeSlotPush, priority, machine)
                .pipe(
                    distinctUntilChanged(
                        (previous, push) => previous.kind === 'received' && push.kind === 'received' && previous.event.root === push.event.root
                    )
                );
        if ('mentions' in watch)
            return sources.seatedSubscription$(
                { subscribeMethod: 'logsSubscribe', params: [{ mentions: [watch.mentions] }, { commitment: 'finalized' }], unsubscribeMethod: 'logsUnsubscribe' },
                decodeLogsPush,
                priority,
                machine
            );
        if ('signature' in watch) {
            const { commitment } = watch;
            const signature$ = isObservable(watch.signature) ? watch.signature : of(watch.signature);
            return signature$.pipe(
                switchMap((signature) =>
                    sources.seatedSubscription$(
                        { subscribeMethod: 'signatureSubscribe', params: [signature, { commitment }], unsubscribeMethod: 'signatureUnsubscribe' },
                        decodeSignaturePush,
                        priority,
                        machine
                    )
                )
            );
        }
        const address$ = isObservable(watch.account) ? watch.account : of(watch.account);
        return address$.pipe(
            switchMap((address) =>
                sources.seatedSubscription$(
                    {
                        subscribeMethod: 'accountSubscribe',
                        params: [address, { encoding: 'base64', commitment: 'finalized' }],
                        unsubscribeMethod: 'accountUnsubscribe',
                    },
                    decodeAccountPush,
                    priority,
                    machine
                )
            )
        );
    };

    function changes(): ChainChanges<SolanaSlotPush, number>;
    function changes(
        watch: Extract<SolanaWatch, { mentions: unknown }>,
        support?: ApiMethodTransportSupport<SolanaChangesKind, SolanaChangesTransport>
    ): ChainChanges<SolanaLogsPush, SolanaSignatureInfo>;
    function changes(
        watch: Extract<SolanaWatch, { account: unknown }>,
        support?: ApiMethodTransportSupport<SolanaChangesKind, SolanaChangesTransport>
    ): ChainChanges<SolanaAccountPush, SolanaAccountInfo>;
    function changes(
        watch: Extract<SolanaWatch, { signature: unknown }>,
        support?: ApiMethodTransportSupport<SolanaChangesKind, SolanaChangesTransport>
    ): ChainChanges<SolanaSignaturePush, SolanaSignatureStatus>;
    function changes(
        watch?: SolanaWatch,
        support: ApiMethodTransportSupport<SolanaChangesKind, SolanaChangesTransport> = 'any'
    ): ChainChanges<SolanaPush, SolanaPolled> {
        const inOrder = sources.subscriptionTransports(support);
        return startChainChangesMachine({
            subscribable$: sources.usableInOrder$(inOrder),
            transports: inOrder,
            // The websocket's pool is asked for a seat only when the support lets the trigger subscribe there.
            seatedOn: (started$): Partial<Record<SubscriptionTransport, Observable<SeatedSubscriptionEvent<SolanaPush>>>> =>
                inOrder.includes('websocket')
                    ? {
                          websocket: started$.pipe(
                              take(1),
                              switchMap((machine) => pushes$(machine, subscriptionSeatPriority(support, 'websocket'), watch))
                          ),
                      }
                    : {},
            // The slot comes from the clock, with no request, so a poll's one request is the data itself. What the watch
            // names is read as it is now, never from the last slot read, so a gap while the connection was down stays a gap.
            poll$: (lastSlot, machine): Observable<Poll<SolanaPolled> | undefined> =>
                clock$.pipe(
                    take(1),
                    switchMap((clock) => positionReached$(clock)),
                    switchMap((latest) => {
                        if (lastSlot !== undefined && latest <= lastSlot) return of(undefined);
                        return reads
                            .read$('calls', machine, (client) => watchedData$(client, watch), 'any')
                            .pipe(map((polled) => ({ lastPolled: latest, changed: polled.length > 0, polled })));
                    })
                ),
            callsUsable$: reads.readable$('calls', false, 'any'),
            pollIntervalMs,
        });
    }
    return changes;
}

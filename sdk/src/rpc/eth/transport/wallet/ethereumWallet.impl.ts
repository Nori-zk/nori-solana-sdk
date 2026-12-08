import {
    catchError,
    defer,
    distinctUntilChanged,
    EMPTY,
    filter,
    fromEvent,
    map,
    merge,
    NEVER,
    type Observable,
    of,
    pairwise,
    ReplaySubject,
    scan,
    share,
    Subject,
    Subscription,
    switchMap,
    take,
    tap,
    timer,
    withLatestFrom,
} from 'rxjs';
import { type ResolveNodeData, type RunningMachine } from '@yaw-rx/ystate';
import { BrowserProvider, toQuantity } from 'ethers';
import { messageOf } from '../../../../utils/messageOf.js';
import { currentNode$, type StartedMachine } from '../../../../utils/machines.js';
import { grantedClients, type GrantedSend, type RequestResult } from '../../../connection/transport/http/grants.js';
import {
    type HealthCheckTimings,
    resolveHealthCheckTimings,
} from '../../../connection/healthCheckTimings.js';
import { onOtherChain } from '../../../connection/chain/chain.js';
import { walletChain } from '../../../connection/chain/wallet.js';
import { connectionReadyOutcomesTransitions } from '../../../connection/connectionReadyOutcomes.impl.js';
import { connectingChecks, connectionTransitions, wrongNetworkTransitions } from '../../../connection/connection.impl.js';
import { type ChannelClose } from '../../../connection/transport/websocket/channel.js';
import { type TransportFailure } from '../../../connection/probe/check.js';
import { createEthereumWalletConnectionProbeMachine } from '../../../connection/probe/probes/transports/ethereumWalletProbe.impl.js';
import { SERVING_NODES } from '../../../connection/connection.js';
import { type ConnectionProbeMachine } from '../../../connection/probe/connectionProbe.impl.js';
import { transportFailureCheckStarted$ } from '../../../connection/probe/connectionProbeOutcomes.js';
import { type NetworkMachine } from '../../../connection/network.impl.js';
import { pacedTransitions, probeFailedWhileOverwhelmed$ } from '../../../connection/pacedConnection.impl.js';
import { pooledClients } from '../../../connection/transport/websocket/seatPool.js';
import {
    type WalletChannel,
    type WalletSubscription,
    type WalletSubscriptions,
    walletSubscriptionTransport,
} from './subscriptions.js';
import {
    type Eip1193EventProvider,
    eip1193Event$,
    type Eip1193Events,
    LIMIT_EXCEEDED,
    requestErrorCode,
    USER_REJECTED_REQUEST,
} from '../../eip1193.js';
import { chainId$ } from '../../chainId.js';
import { type Transport } from '../../../connection/transport/transport.js';
import {
    EthereumWalletGraph,
    type EthereumWalletState,
    type WalletInfo,
} from './ethereumWallet.js';
import { isNode, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

/** A wallet as it announces itself (EIP-6963): who it is, and its provider. */
export interface WalletAnnouncement {
    info: WalletInfo;
    provider: Eip1193EventProvider;
}

/** The legacy `window.ethereum`, offered when no wallet announces itself. */
const LEGACY_WALLET_INFO: WalletInfo = {
    uuid: 'window.ethereum',
    name: 'Browser wallet',
    icon: '',
    rdns: '',
};

export interface EthereumWalletOptions extends HealthCheckTimings {
    /** The chain the proof request queue lives on. */
    expectedChainId: bigint;
    /** How long to wait for wallets to announce themselves, in ms (default: 500). */
    walletSearchMs?: number;
    /** How long a request to switch chain may go unanswered before it counts as failed, in ms (default: 60000). */
    switchTimeoutMs?: number;
    /**
     * Where wallets announce themselves (EIP-6963); the window by default.
     * Outside a browser, with none given, no wallet can announce itself.
     */
    walletEvents?: EventTarget;
    /**
     * The legacy injected wallet, used when no wallet announces itself;
     * `window.ethereum` by default.
     */
    injectedProvider?: Eip1193EventProvider;
}

/**
 * What a switch request failed with. A request that succeeds sends nothing
 * here: the wallet's chain moving is its acceptance.
 */
type SwitchResult = RequestResult<never>;

/**
 * Whether the user declined to switch chain.
 *
 * @param result How the switch request came back.
 * @returns `true` when it was declined.
 */
const isSwitchDeclined = (result: SwitchResult): result is { failed: unknown } =>
    'failed' in result && requestErrorCode(result.failed) === USER_REJECTED_REQUEST;

/**
 * Whether an announcement event carries a wallet as EIP-6963 describes it:
 * its info as strings, and a provider that can make requests. Announcements
 * come from third-party extensions, so they are checked, not assumed.
 *
 * @param event An `eip6963:announceProvider` event.
 * @returns `true` when its `detail` is a wallet announcement.
 */
function isWalletAnnouncement(
    event: Event
): event is CustomEvent<WalletAnnouncement> {
    if (typeof CustomEvent === 'undefined' || !(event instanceof CustomEvent))
        return false;
    const detail: unknown = event.detail;
    if (typeof detail !== 'object' || detail === null) return false;
    if (!('info' in detail) || !('provider' in detail)) return false;
    const { info, provider } = detail;
    return (
        typeof info === 'object' &&
        info !== null &&
        'uuid' in info &&
        typeof info.uuid === 'string' &&
        'name' in info &&
        typeof info.name === 'string' &&
        'icon' in info &&
        typeof info.icon === 'string' &&
        'rdns' in info &&
        typeof info.rdns === 'string' &&
        typeof provider === 'object' &&
        provider !== null &&
        'request' in provider &&
        typeof provider.request === 'function'
    );
}

/**
 * The window, where wallets announce themselves, if there is one: in a
 * browser the global object is the window, an `EventTarget`; in Node it is not.
 *
 * @returns The window, or `undefined` outside a browser.
 */
export function browserWindow(): EventTarget | undefined {
    const target: unknown = globalThis;
    return typeof EventTarget !== 'undefined' && target instanceof EventTarget
        ? target
        : undefined;
}

/**
 * Wallets announcing themselves on `walletEvents` (EIP-6963
 * `eip6963:announceProvider`).
 *
 * @param walletEvents Where wallets announce themselves.
 * @returns Each valid announcement, as it arrives.
 */
function walletAnnouncement$(
    walletEvents: EventTarget
): Observable<WalletAnnouncement> {
    return fromEvent(walletEvents, 'eip6963:announceProvider').pipe(
        filter(isWalletAnnouncement),
        map((event) => event.detail)
    );
}

/**
 * A wallet's EIP-1193 provider whose every request goes through the grants
 * (`send$`); its events are the wallet's own. EIP-1193 requests return a
 * promise, so the grants' answer becomes one here.
 *
 * @param provider The wallet's provider.
 * @param send$ Sends a request on its subscriber's turn.
 * @returns The provider, its requests on the subscriber's turns.
 */
function grantedWalletProvider(provider: Eip1193EventProvider, send$: GrantedSend): Eip1193EventProvider {
    return {
        request: (request) =>
            new Promise((resolve, reject) => {
                send$(() => defer(() => provider.request(request))).subscribe({ next: resolve, error: reject });
            }),
        on: (event, listener) => provider.on?.(event, listener),
        removeListener: (event, listener) => provider.removeListener?.(event, listener),
    };
}

/** Whether the wallet turned a request away for too many requests: it rejects with EIP-1474's "Limit exceeded". */
const turnedAway = (result: RequestResult<unknown>): boolean =>
    'failed' in result && requestErrorCode(result.failed) === LIMIT_EXCEEDED;

/**
 * Whether the wallet answered a request: with a result, or with an error
 * carrying a code. EIP-1193's disconnected codes (4900, 4901) and a failure
 * with no code (a timeout) are no answer.
 */
const walletAnswered = (result: RequestResult<unknown>): boolean => {
    if ('answered' in result) return true;
    const code = requestErrorCode(result.failed);
    return code !== undefined && code !== 4900 && code !== 4901;
};

/**
 * Opens the user's wallet for reads and runs its machine: finds the user's
 * wallets, settles which one reads go through, follows which chain it is
 * on, and checks that reads through it work. Every request through the
 * wallet takes a turn from its grants (`grantedClients`). Ethers providers
 * over the wallet are made afresh each time the machine comes to serve
 * requests (ethers caches the network it detected and fails every call
 * after a change).
 *
 * Every subscription through the wallet goes through the wallet's pool
 * (`pooledClients`), one per wallet: it seats them, makes them again each
 * time the wallet comes to serve, and cuts them when the wallet refuses a
 * subscribe for too many requests.
 *
 * @param options The expected chain, how long to search for wallets, and timings.
 * @param network The running network machine the connection follows.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param chainPosition$ Ethereum's current block, from its clock, which each subscription's lag is measured against.
 * @returns
 *   - `connection`: the running wallet machine.
 *   - `connectionProbe`: its running probe (`createEthereumWalletConnectionProbeMachine`).
 *   - `current(subscriber)`: the subscriber's ethers provider over the wallet, made afresh on each entry into `ready` or `overwhelmed`.
 *   - `currentWalletProvider(subscriber)`: the chosen wallet's EIP-1193 provider, its requests on the subscriber's turns, if one is chosen.
 *   - `chooseWallet(uuid)`: picks one of several wallets, while choosing.
 *   - `switchToExpectedChain()`: asks the wallet to switch, once, while on another chain.
 *   - `walletProvider$(subscriber)`: the chosen wallet's provider, its requests on the subscriber's turns, once there is one.
 *   - `walletEvents$`: the chosen wallet's events alone, once there is one.
 *   - `load$`: each second's count of the requests through the wallet, and the rate after it.
 *   - `uuid$`, `subscriptionsOf(uuid, machine)`, `metrics$`, `warnings$`: the chosen wallet's subscriptions through
 *     its pool, and the pool's measurements and warnings.
 *   - `close()`: moves the machine to `closed`.
 */
export function ethereumWallet(
    options: EthereumWalletOptions,
    network: NetworkMachine,
    networkConnectionProbe: Pick<ConnectionProbeMachine, 'checkNow'>,
    chainPosition$: Observable<bigint>
) {
    const {
        expectedChainId,
        walletSearchMs = 500,
        switchTimeoutMs = 60_000,
        walletEvents = browserWindow(),
        injectedProvider = (globalThis as { ethereum?: Eip1193EventProvider })
            .ethereum,
    } = options;
    const timings = resolveHealthCheckTimings(options);

    const chooseWallet$ = new Subject<string>();
    const switchToExpectedChain$ = new Subject<void>();
    const connectionProbe$ = new ReplaySubject<ConnectionProbeMachine>(1);
    const close$ = new Subject<void>();
    const started$ = new ReplaySubject<StartedMachine<EthereumWalletState>>(1);
    const state$ = currentNode$(started$);

    // Every wallet that has announced itself, by uuid, and each one as it does.
    const wallets = new Map<string, WalletAnnouncement>();
    const announced$ = new Subject<WalletAnnouncement>();
    const subscriptions = new Subscription();
    subscriptions.add(
        (walletEvents ? walletAnnouncement$(walletEvents) : EMPTY).subscribe(
            (announcement) => {
                if (wallets.has(announcement.info.uuid)) return;
                wallets.set(announcement.info.uuid, announcement);
                announced$.next(announcement);
            }
        )
    );
    // Ask every installed wallet to announce itself (EIP-6963).
    walletEvents?.dispatchEvent(new Event('eip6963:requestProvider'));

    // Every request through a wallet takes a turn from its grants: one granted provider per wallet (by uuid) and subscriber.
    const granted = grantedClients<Eip1193EventProvider>({
        clientOn: (uuid, send$) => {
            const announcement = wallets.get(uuid);
            if (announcement === undefined) throw new Error(`No wallet announced itself as ${uuid}.`);
            return grantedWalletProvider(announcement.provider, send$);
        },
        turnedAway,
        reachedEndpoint: walletAnswered,
    }, options.quietSecondsToLift);
    // The running wallet machine, once started: the subscriber its own requests (chain asks, switch requests) take their turns as.
    const running$ = new ReplaySubject<RunningMachine>(1);

    // The chosen wallet, by uuid, from the wallet the machine carries.
    const chosenUuid$ = state$.pipe(
        map(({ data }) => ('wallet' in data ? data.wallet.uuid : undefined)),
        filter((uuid): uuid is string => uuid !== undefined && wallets.has(uuid)),
        distinctUntilChanged(),
        share({
            connector: () => new ReplaySubject(1),
            resetOnRefCountZero: false,
        })
    );
    // The chosen wallet's provider: its events, and what its requests go to through the grants.
    const walletProvider$ = chosenUuid$.pipe(
        map((uuid) => wallets.get(uuid)?.provider),
        filter(
            (provider): provider is Eip1193EventProvider =>
                provider !== undefined
        )
    );
    /**
     * The chosen wallet's provider for one subscriber: every request takes
     * the subscriber's turn, its events are the wallet's own.
     *
     * @param subscriber The machine the requests are for.
     * @returns The provider, once a wallet is chosen, and each wallet chosen after.
     */
    const grantedWalletProvider$ = (subscriber: RunningMachine): Observable<Eip1193EventProvider> =>
        chosenUuid$.pipe(map((uuid) => granted.clientOf(uuid, subscriber)));

    // The search's three outcome edges share one look at what announced
    // itself in time; the legacy wallet counts only when none did.
    const search$ = timer(walletSearchMs).pipe(
        map(() => {
            const found = [...wallets.values()];
            const legacy =
                found.length === 0 && injectedProvider
                    ? { info: LEGACY_WALLET_INFO, provider: injectedProvider }
                    : undefined;
            if (legacy) wallets.set(legacy.info.uuid, legacy);
            return legacy ? [legacy.info] : found.map(({ info }) => info);
        }),
        share()
    );

    /**
     * A wallet asked for its chain (`eth_chainId`), on the machine's turns; each request times out from when it is sent.
     *
     * @param uuid The wallet.
     * @param timeoutMs How long a request may go unanswered once sent, in ms.
     * @param joinsIdenticalRequests Whether it may join an identical request already sent.
     * @returns The chain id, once; errors when the wallet does not answer.
     */
    const askChain = (uuid: string, timeoutMs: number, joinsIdenticalRequests?: boolean): Observable<string> =>
        running$.pipe(
            take(1),
            switchMap((running) => {
                const provider = granted.clientOf(uuid, running, timeoutMs, joinsIdenticalRequests);
                return chainId$((method) => defer(() => provider.request({ method })).pipe(map((result) => BigInt(result as string))));
            })
        );
    // Each switch request of ours that succeeds: the wallet is on the chain it was asked to switch to.
    const switched$ = new Subject<{ uuid: string; chain: string }>();
    // The wallet's chain, driven by each attempt to connect, each entry into `connecting`: asked until it answers, then
    // each `chainChanged`, and each switch of ours that succeeds; with its changes within each attempt.
    const { chain$, changes$: chainChangesWithinAttempt$ } = walletChain({
        attempt$: state$.pipe(
            filter(isNode('connecting')),
            map(({ data }) => ({ uuid: data.wallet.uuid, rdns: data.wallet.rdns || data.wallet.uuid }))
        ),
        probe$: connectionProbe$,
        ask: (uuid) => askChain(uuid, timings.healthCheckTimeoutMs),
        chainChanged$: (uuid) => {
            const provider = wallets.get(uuid)?.provider;
            return provider === undefined
                ? EMPTY
                : eip1193Event$(provider, 'chainChanged').pipe(map((chainId) => BigInt(chainId as string).toString()));
        },
        switched$: (uuid) =>
            switched$.pipe(
                filter((switched) => switched.uuid === uuid),
                map(({ chain }) => chain)
            ),
    });
    const expectedChain = expectedChainId.toString();

    // One switch request per entry into `askingToSwitchChain`. A request that succeeds is our own change of the
    // wallet's chain, so it moves the wallet's chain, which is the acceptance, and sends nothing here.
    const switchResult$ = runOnceOnEntry$(
        state$,
        'askingToSwitchChain',
        (asking): Observable<SwitchResult> =>
            walletProvider$.pipe(
                take(1),
                switchMap(() => running$.pipe(take(1))),
                switchMap((running) =>
                    defer(() =>
                        granted.clientOf(asking.wallet.uuid, running).request({
                            method: 'wallet_switchEthereumChain',
                            params: [{ chainId: toQuantity(expectedChainId) }],
                        })
                    ).pipe(
                        tap(() => switched$.next({ uuid: asking.wallet.uuid, chain: expectedChain })),
                        switchMap(() => NEVER),
                        catchError((error: unknown) => of<SwitchResult>({ failed: error }))
                    )
                )
            )
    );

    // On each entry into `connecting`, the probe forced and then the chain checked, of the chosen wallet.
    const { probeChecked$, chainChecked$ } = connectingChecks({
        state$,
        probe$: connectionProbe$,
        chain$,
        expectedChain,
        url$: (data) => of((data as { wallet: WalletInfo }).wallet.rdns),
    });
    // The wallet's `wrongNetwork` also carries why the last request to switch chain failed.
    const wrongNetworkData = { lastSwitchError: '' };

    const machine = EthereumWalletGraph.implement({
        ...pacedTransitions<ResolveNodeData<typeof EthereumWalletGraph.nodes, 'ready'>>({
            granted,
            state$,
            // A wallet's requests are granted per wallet.
            endpointOf: ({ wallet }) => wallet.uuid,
        }),
        ...connectionReadyOutcomesTransitions<{ wallet: WalletInfo }, typeof wrongNetworkData>({
            connectionProbe$,
            chain$,
            expectedChain,
            state$,
            carry: ({ wallet }) => ({ wallet }),
            wrongNetworkData,
        }),
        ...wrongNetworkTransitions<{ wallet: WalletInfo }, typeof wrongNetworkData>({
            chainChecked$,
            expectedChain,
            carry: ({ wallet }) => ({ wallet }),
            wrongNetworkData,
        }),
        ...connectionTransitions<{ wallet: WalletInfo }>({
            probeChecked$,
            chainChecked$,
            expectedChain,
            readFailed$: connectionProbe$.pipe(
                switchMap((probe) => merge(transportFailureCheckStarted$(probe), probeFailedWhileOverwhelmed$(probe, state$)))
            ),
            networkWentOffline$: network.state$.pipe(filter(isNode('offline'))),
            networkCameOnline$: network.state$.pipe(filter(isNode('online'))),
            close$,
            state$,
            timings,
            carry: ({ wallet }) => ({ wallet }),
        }),
        foundOneWallet: {
            $: () => search$.pipe(filter((found) => found.length === 1)),
            next: ([wallet]) => ({ wallet, failedChecks: 0 }),
        },
        foundSeveralWallets: {
            $: () => search$.pipe(filter((found) => found.length > 1)),
            next: (found) => ({ wallets: found }),
        },
        foundNoWallet: {
            $: () => search$.pipe(filter((found) => found.length === 0)),
            next: () => ({}),
        },
        walletAnnounced: {
            $: () => announced$,
            next: ({ info }, _dest, source) =>
                'wallets' in source
                    ? { wallets: [...source.wallets, info] }
                    : { wallet: info, failedChecks: 0 },
        },
        chooseWallet: {
            $: () =>
                chooseWallet$.pipe(
                    map((uuid) => wallets.get(uuid)?.info),
                    filter((info): info is WalletInfo => info !== undefined)
                ),
            next: (wallet) => ({ wallet, failedChecks: 0 }),
        },
        // The wallet's chain changing. While `ready`, a change is to another chain, which is `switchedToWrongNetwork`
        // instead.
        walletChangedChain: {
            $: () =>
                chainChangesWithinAttempt$.pipe(
                    withLatestFrom(state$),
                    filter(([on, state]) => !(state.node === 'ready' && onOtherChain(on, expectedChain))),
                    map(([on]) => on)
                ),
            next: (_chainChanged, _dest, source) => ({
                wallet: source.wallet,
                failedChecks: 0,
            }),
        },
        switchToExpectedChain: {
            $: () => switchToExpectedChain$,
            next: (_request, _dest, source) => ({
                wallet: source.wallet,
                url: source.url,
                found: source.found,
                expected: source.expected,
                failedChecks: source.failedChecks,
            }),
        },
        // The user declined to switch.
        switchDeclined: {
            $: () => switchResult$.pipe(filter(isSwitchDeclined)),
            next: (_declined, _dest, source) => source,
        },
        // The switch request failed in any other way, with the wallet's error.
        switchRequestFailed: {
            $: () =>
                switchResult$.pipe(
                    filter((result): result is { failed: unknown } => 'failed' in result && !isSwitchDeclined(result))
                ),
            next: ({ failed }, _dest, source) => ({ ...source, lastSwitchError: messageOf(failed) }),
        },
        // A switch request left unanswered goes back to `wrongNetwork`, from where the app may ask again.
        switchTimedOut: {
            $: () => timer(switchTimeoutMs),
            next: (_timedOut, _dest, source) => ({
                wallet: source.wallet,
                url: source.url,
                found: source.found,
                expected: source.expected,
                failedChecks: source.failedChecks,
                lastSwitchError: `The wallet did not answer the request to switch chain within ${switchTimeoutMs} ms.`,
            }),
        },
        walletDisconnected: {
            $: () =>
                walletProvider$.pipe(
                    switchMap((provider) => eip1193Event$(provider, 'disconnect'))
                ),
            next: (_disconnected, _dest, source) => ({
                wallet: source.wallet,
                url: source.wallet.rdns,
                failedChecks: 1,
                error: 'The wallet disconnected from every chain.',
            }),
        },
        walletConnected: {
            $: () =>
                walletProvider$.pipe(
                    switchMap((provider) => eip1193Event$(provider, 'connect'))
                ),
            next: (_connected, _dest, source) => ({
                wallet: source.wallet,
                failedChecks: 0,
            }),
        },
    });

    const connection = machine.close().start('lookingForWallets');
    started$.next(connection);
    running$.next(connection);

    // The wallet's subscriptions go through its pool, one per wallet (by uuid). A session is each stretch the wallet
    // serves requests: it ends when the wallet leaves `ready` or `overwhelmed`, or disconnects from every chain.
    const servesRequests$ = connection.state$.pipe(
        map(({ node }) => SERVING_NODES.includes(node)),
        distinctUntilChanged()
    );
    const pooled = pooledClients<WalletChannel, unknown, WalletSubscriptions, WalletSubscription>(
        {
            providerOf: (machine) => (chosenUuid === undefined ? undefined : granted.clientOf(chosenUuid, machine)),
        },
        {
            url$: chosenUuid$,
            serving$: servesRequests$.pipe(
                scan(({ session }, serves) => ({ serves, session: serves ? session + 1 : session }), { serves: false, session: 0 }),
                filter(({ serves }) => serves),
                map(({ session }) => session)
            ),
            closes$: merge(
                servesRequests$.pipe(
                    pairwise(),
                    filter(([served, serves]) => served && !serves),
                    map((): ChannelClose => ({ closed: 'byUs', at: Date.now() }))
                ),
                walletProvider$.pipe(
                    switchMap((provider) => eip1193Event$(provider, 'disconnect')),
                    map(
                        (): ChannelClose => ({
                            closed: 'byEndpoint',
                            at: Date.now(),
                            code: 4900,
                            reason: 'The wallet disconnected from every chain.',
                        })
                    )
                )
            ),
            // No wallet is known to send a message saying it is sent too many pushes.
            received$: EMPTY,
        },
        walletSubscriptionTransport,
        networkConnectionProbe,
        chainPosition$
    );
    // The pool of a wallet that is no longer the chosen one is released.
    subscriptions.add(
        chosenUuid$.pipe(pairwise()).subscribe(([left]) => pooled.release(left, `The wallet ${left} is no longer the chosen one.`))
    );

    // The wallet's probe: its checks of the chosen wallet, from every request sent to it, on the machine's own turns.
    // Its test query asks the chain on its own, never joining an identical request, so its answer answers it.
    const connectionProbe = createEthereumWalletConnectionProbeMachine({
        uuid$: chosenUuid$,
        evidenceOf: granted.evidenceOf,
        disconnected$: walletProvider$.pipe(
            switchMap((provider) => eip1193Event$(provider, 'disconnect')),
            map((): TransportFailure => ({ reason: 'The wallet disconnected from every chain.', code: 4900 }))
        ),
        testQuery: (uuid, timeoutMs) => askChain(uuid, timeoutMs, false),
        intervalMs: timings.healthCheckIntervalMs,
        timeoutMs: timings.healthCheckTimeoutMs,
    });
    connectionProbe$.next(connectionProbe);

    // Fresh ethers providers over the wallet, one per subscriber, on each
    // entry into a node that serves requests (`ready`, `overwhelmed`) from
    // another node; `stillReady` and moving between the two keep them.
    let serving:
        | { uuid: string; made: BrowserProvider[]; bySubscriber: WeakMap<RunningMachine, BrowserProvider> }
        | undefined;
    let chosenUuid: string | undefined;
    subscriptions.add(
        chosenUuid$.subscribe((uuid) => {
            chosenUuid = uuid;
        })
    );
    subscriptions.add(
        connection.state$
            .pipe(
                map((state) =>
                    state.node === 'ready' || state.node === 'overwhelmed' ? state.data.wallet.uuid : undefined
                ),
                distinctUntilChanged(),
                filter((uuid): uuid is string => uuid !== undefined)
            )
            .subscribe((uuid) => {
                serving?.made.forEach((client) => client.destroy());
                serving = { uuid, made: [], bySubscriber: new WeakMap() };
            })
    );
    subscriptions.add(
        connection.status$
            .pipe(filter((status) => status !== 'running'))
            .subscribe(() => {
                serving?.made.forEach((client) => client.destroy());
                connectionProbe.stop();
                granted.close();
                pooled.close();
                subscriptions.unsubscribe();
            })
    );

    /**
     * The subscriber's ethers provider over the wallet, every request of
     * which takes the subscriber's turn; made afresh on each entry into a
     * node that serves requests.
     *
     * @param subscriber The machine the requests are for.
     * @returns The provider, or `undefined` before the wallet first serves requests.
     */
    const current = (subscriber: RunningMachine): BrowserProvider | undefined => {
        if (serving === undefined) return undefined;
        const made = serving.bySubscriber.get(subscriber);
        if (made !== undefined) return made;
        const client = new BrowserProvider(granted.clientOf(serving.uuid, subscriber));
        serving.made.push(client);
        serving.bySubscriber.set(subscriber, client);
        return client;
    };

    return {
        connection,
        /** The wallet's checks, each one shown as it happens. */
        connectionProbe,
        current,
        currentWalletProvider: (subscriber: RunningMachine): Eip1193EventProvider | undefined =>
            chosenUuid === undefined ? undefined : granted.clientOf(chosenUuid, subscriber),
        chooseWallet: (uuid: string) => chooseWallet$.next(uuid),
        switchToExpectedChain: () => switchToExpectedChain$.next(),
        walletProvider$: grantedWalletProvider$,
        load$: chosenUuid$.pipe(switchMap((uuid) => granted.loadOf(uuid))),
        walletEvents$: walletProvider$.pipe(
            map(
                (provider): Eip1193Events => ({
                    on: (event, listener) => provider.on?.(event, listener),
                    removeListener: (event, listener) => provider.removeListener?.(event, listener),
                })
            )
        ),
        /** The chosen wallet's uuid, as it changes: what its pool is for. */
        uuid$: chosenUuid$,
        /** The chosen wallet's subscriptions, through its pool, on the machine's behalf. */
        subscriptionsOf: (uuid: string, machine: RunningMachine): WalletSubscriptions => pooled.clientOf(uuid, machine),
        /** Each second's measurements of the chosen wallet's pool. */
        metrics$: chosenUuid$.pipe(switchMap((uuid) => pooled.metricsOf(uuid))),
        /** The `only` subscriptions the chosen wallet will not carry, as they change. */
        warnings$: chosenUuid$.pipe(switchMap((uuid) => pooled.warningsOf(uuid))),
        close: () => close$.next(),
    } satisfies Transport;
}

/** The user's wallet with its running machine and its controls. */
export type EthereumWallet = ReturnType<typeof ethereumWallet>;

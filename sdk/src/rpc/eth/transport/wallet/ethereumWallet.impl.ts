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
    takeUntil,
    tap,
    timer,
    withLatestFrom,
} from 'rxjs';
import { type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import { untilStopped } from '@yaw-rx/ystate/operators';
import { BrowserProvider, toQuantity } from 'ethers';
import { messageOf } from '../../../../utils/messageOf.js';
import { currentNode$ } from '../../../../utils/machines.js';
import { isStringArray } from '../../../../utils/validation/index.js';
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
import { type WalletSubscriptions, walletSubscriptionTransport } from './subscriptions.js';
import {
    type Eip1193EventProvider,
    eip1193Event$,
    type Eip1193Events,
    LIMIT_EXCEEDED,
    requestErrorCode,
    USER_REJECTED_REQUEST,
} from '../../eip1193.js';
import { chainId$, chainIdOf } from '../../chainId.js';
import { EthereumWalletGraph, type WalletInfo } from './ethereumWallet.js';
import { EthereumWalletConnectionGraph } from './ethereumWalletConnection.js';
import { createWalletAccountShareMachine } from '../../../connection/transport/wallet/walletAccountShare.impl.js';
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
const isSwitchDeclined = (result: SwitchResult) =>
    'failed' in result && requestErrorCode(result.failed) === USER_REJECTED_REQUEST;

/**
 * Whether the wallet answered an ask for its accounts.
 *
 * @param result How the ask came back.
 * @returns `true` when the wallet answered.
 */
const isAnswered = <TAnswer>(result: RequestResult<TAnswer>) => 'answered' in result;

/**
 * Whether the wallet in use is another wallet than the one before it.
 *
 * @param wallets The wallet in use before, and now.
 * @returns `true` when it is another wallet.
 */
const isAnotherWallet = ([previous, next]: [WalletInfo, WalletInfo]): boolean => previous.uuid !== next.uuid;

/**
 * A wallet's accounts as `eth_accounts`, `eth_requestAccounts` and `accountsChanged` give them: a list of
 * addresses. Wallets are third-party extensions, so what they give is checked, not assumed; anything else shares no
 * account.
 *
 * @param answer What the wallet gave.
 * @returns The addresses, or none.
 */
const accountsIn = (answer: unknown): readonly string[] => (isStringArray(answer) ? answer : []);

/**
 * The account a wallet shares with the app: the first of its accounts, the account the wallet acts as.
 *
 * @param accounts The wallet's accounts.
 * @returns The account's address, or `undefined` when the wallet shares none.
 */
const sharedAccount = (accounts: readonly string[]): string | undefined => accounts[0];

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
 * Opens the user's Ethereum wallet. The wallet machine (`EthereumWalletGraph`) finds the user's wallets and settles
 * which one the app uses, with the account it shares, and owns the two machines that need a wallet in use:
 *
 * - its connection (`EthereumWalletConnectionGraph`), started with its probe once the wallet machine first has a
 *   wallet in use: it follows which chain that wallet is on and checks that reads through it work, and connects
 *   again on each swap;
 * - asking the wallet in use to share an account (`WalletAccountShareGraph`).
 *
 * Every request through the wallet takes a turn from its grants (`grantedClients`), kept per wallet. Ethers
 * providers over the wallet are made afresh each time the connection comes to serve requests (ethers caches the
 * network it detected and fails every call after a change). Every subscription through the wallet goes through the
 * wallet's pool (`pooledClients`), one per wallet: it seats them, makes them again each time the connection comes to
 * serve, and cuts them when the wallet refuses a subscribe for too many requests.
 *
 * @param options The expected chain, how long to search for wallets, and timings.
 * @param network The running network machine the connection follows.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param chainPosition$ Ethereum's current block, from its clock, which each subscription's lag is measured against.
 * @returns
 *   - `wallet`: the running wallet machine, with:
 *     - `chooseWallet(uuid)`: picks one of several wallets while choosing, or swaps to another while one is in use;
 *     - `accountShare`: the running machine asking the wallet in use to share an account, with `shareAccount()`;
 *     - `connection$`: the running connection machine, once the wallet machine first has a wallet in use, with its
 *       `connectionProbe`, its grants' `load$`, its pool's `metrics$` and `warnings$`, and `switchToExpectedChain()`;
 *     - `stop()`: stops it, the account share, the connection and its probe, and closes the grants and the pool.
 *   - For the chain the wallet is a transport of:
 *     - `current(subscriber)`: the subscriber's ethers provider over the wallet, made afresh on each entry into
 *       `ready` or `overwhelmed`;
 *     - `currentWalletProvider(subscriber)`: the wallet in use's EIP-1193 provider, its requests on the subscriber's
 *       turns, if one is in use;
 *     - `walletProvider$(subscriber)`: the same, once a wallet is in use, and each wallet put in use after;
 *     - `walletEvents$`: the wallet in use's events alone;
 *     - `uuid$`, `subscriptionsOf(uuid, machine)`: the wallet in use, and its subscriptions through its pool.
 */
export function ethereumWallet(
    options: EthereumWalletOptions,
    network: NetworkMachine,
    networkConnectionProbe: ConnectionProbeMachine,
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
    const walletStarted$ = new ReplaySubject<RunningMachineSet<typeof EthereumWalletGraph.nodes, typeof EthereumWalletGraph.edges>>(1);
    const walletState$ = currentNode$(walletStarted$);
    // The running connection machine, for its own requests and its states, and as the wallet hands it out.
    const runningConnection$ = new ReplaySubject<
        RunningMachineSet<typeof EthereumWalletConnectionGraph.nodes, typeof EthereumWalletConnectionGraph.edges>
    >(1);
    const state$ = currentNode$(runningConnection$);

    // Every wallet that has announced itself, by uuid, each one as it does, and all of them as the list grows.
    const wallets = new Map<string, WalletAnnouncement>();
    const announced$ = new Subject<WalletAnnouncement>();
    const walletList$ = new ReplaySubject<WalletInfo[]>(1);
    walletList$.next([]);
    const addWallet = (announcement: WalletAnnouncement): void => {
        wallets.set(announcement.info.uuid, announcement);
        walletList$.next([...wallets.values()].map(({ info }) => info));
    };
    const subscriptions = new Subscription();
    subscriptions.add(
        (walletEvents ? walletAnnouncement$(walletEvents) : EMPTY).subscribe(
            (announcement) => {
                if (wallets.has(announcement.info.uuid)) return;
                addWallet(announcement);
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
    // The wallet machine stopping, which ends every stream its nodes hand out.
    const walletStopped$ = walletStarted$.pipe(
        switchMap((walletMachine) => walletMachine.status$),
        filter((status) => status !== 'running')
    );

    // The wallet in use, from the wallet machine's `walletInUse`.
    const walletInUse$ = walletState$.pipe(
        filter(isNode('walletInUse')),
        map(({ data }) => data.wallet),
        filter((wallet) => wallets.has(wallet.uuid)),
        distinctUntilChanged((last, next) => last.uuid === next.uuid),
        share({
            connector: () => new ReplaySubject(1),
            resetOnRefCountZero: false,
        })
    );
    const walletInUseUuid$ = walletInUse$.pipe(map(({ uuid }) => uuid));
    // The wallet in use's provider: its events, and what its requests go to through the grants.
    const walletProvider$ = walletInUseUuid$.pipe(
        map((uuid) => wallets.get(uuid)?.provider),
        filter((provider) => provider !== undefined)
    );
    /**
     * The wallet in use's provider for one subscriber: every request takes
     * the subscriber's turn, its events are the wallet's own.
     *
     * @param subscriber The machine the requests are for.
     * @returns The provider, once a wallet is in use, and each wallet put in use after.
     */
    const grantedWalletProvider$ = (subscriber: RunningMachine): Observable<Eip1193EventProvider> =>
        walletInUseUuid$.pipe(map((uuid) => granted.clientOf(uuid, subscriber)));

    // The search's three outcome edges share one look at what announced
    // itself in time; the legacy wallet counts only when none did.
    const search$ = timer(walletSearchMs).pipe(
        map(() => {
            const found = [...wallets.values()];
            const legacy =
                found.length === 0 && injectedProvider
                    ? { info: LEGACY_WALLET_INFO, provider: injectedProvider }
                    : undefined;
            if (legacy) addWallet(legacy);
            return legacy ? [legacy.info] : found.map(({ info }) => info);
        }),
        share()
    );

    // Whether the connection serves requests (`ready`, `overwhelmed`), as it changes.
    const servesRequests$ = state$.pipe(
        map(({ node }) => SERVING_NODES.includes(node)),
        distinctUntilChanged()
    );

    // The accounts each `eth_requestAccounts` of ours answered with, by wallet: a wallet need not send an
    // `accountsChanged` for them.
    const requested$ = new Subject<{ uuid: string; accounts: readonly string[] }>();

    /**
     * The account a wallet shares with the app: asked (`eth_accounts`, which never prompts the user) on the wallet
     * machine's turn each time the connection comes to serve requests, then each `accountsChanged` and each of our
     * asks it answers. A failed ask
     * is the connection's: its grants take it as evidence, its probe takes the connection out of `ready`, and the
     * account is asked again the next time the connection serves.
     *
     * @param uuid The wallet.
     * @returns The account's address, or `undefined` while the wallet shares none, as it changes.
     */
    const account$ = (uuid: string): Observable<string | undefined> =>
        merge(
            servesRequests$.pipe(
                filter((serves) => serves),
                switchMap(() => walletStarted$.pipe(take(1))),
                switchMap((walletMachine) => {
                    const provider = granted.clientOf(uuid, walletMachine);
                    const asked$ = defer(() => provider.request({ method: 'eth_accounts' })).pipe(
                        map((answer) => ({ answered: accountsIn(answer) })),
                        catchError((error: unknown) => of({ failed: error })),
                        filter(isAnswered),
                        map(({ answered }) => sharedAccount(answered))
                    );
                    const changed$ = eip1193Event$(provider, 'accountsChanged').pipe(map(accountsIn), map(sharedAccount));
                    return merge(asked$, changed$);
                })
            ),
            // The user answers the prompt in the wallet, with the connection up or down.
            requested$.pipe(
                filter((requested) => requested.uuid === uuid),
                map(({ accounts }) => sharedAccount(accounts))
            )
        ).pipe(distinctUntilChanged());

    /**
     * What `walletInUse` holds for a wallet: the wallet, every other wallet the browser offers, and the account the
     * wallet shares, each stream ending when the wallet machine stops.
     *
     * @param wallet The wallet put in use.
     * @returns The node's data.
     */
    const walletInUseData = (wallet: WalletInfo) => ({
        wallet,
        otherWallets$: walletList$.pipe(
            map((list) => list.filter(({ uuid }) => uuid !== wallet.uuid)),
            takeUntil(walletStopped$)
        ),
        account$: account$(wallet.uuid).pipe(
            takeUntil(walletStopped$),
            share({ connector: () => new ReplaySubject(1), resetOnRefCountZero: false })
        ),
    });

    const walletMachine = EthereumWalletGraph.implement({
        foundOneWallet: {
            $: () => search$.pipe(filter((found) => found.length === 1)),
            next: ([wallet]) => walletInUseData(wallet),
        },
        foundSeveralWallets: {
            $: () => search$.pipe(filter((found) => found.length > 1)),
            next: () => ({ wallets$: walletList$.pipe(takeUntil(walletStopped$)) }),
        },
        foundNoWallet: {
            $: () => search$.pipe(filter((found) => found.length === 0)),
            next: () => ({}),
        },
        walletAnnounced: {
            $: () => announced$,
            next: ({ info }) => walletInUseData(info),
        },
        chooseWallet: {
            $: () =>
                chooseWallet$.pipe(
                    map((uuid) => wallets.get(uuid)?.info),
                    filter((info) => info !== undefined)
                ),
            next: walletInUseData,
        },
    })
        .close()
        .start('lookingForWallets');
    walletStarted$.next(walletMachine);

    /**
     * A wallet asked for its chain (`eth_chainId`), on the connection machine's turns; each request times out from
     * when it is sent.
     *
     * @param uuid The wallet.
     * @param timeoutMs How long a request may go unanswered once sent, in ms.
     * @param joinsIdenticalRequests Whether it may join an identical request already sent.
     * @returns The chain id, once; errors when the wallet does not answer.
     */
    const askChain = (uuid: string, timeoutMs: number, joinsIdenticalRequests?: boolean): Observable<string> =>
        runningConnection$.pipe(
            take(1),
            switchMap((running) => {
                const provider = granted.clientOf(uuid, running, timeoutMs, joinsIdenticalRequests);
                return chainId$((method) => defer(() => provider.request({ method })));
            })
        );
    // Each switch request of ours that succeeds: the wallet is on the chain it was asked to switch to.
    const switched$ = new Subject<{ uuid: string; chain: string }>();
    // The wallet's chain, driven by each attempt to connect, each entry into `connecting`, named by the wallet's uuid as
    // the connection names it: asked until it answers, then each `chainChanged`, and each switch of ours that succeeds;
    // with its changes within each attempt.
    const { chain$, changes$: chainChangesWithinAttempt$ } = walletChain({
        attempt$: state$.pipe(
            filter(isNode('connecting')),
            switchMap(() => walletInUseUuid$.pipe(take(1))),
            map((uuid) => ({ id: uuid, url: uuid }))
        ),
        probe$: connectionProbe$,
        ask: (uuid) => askChain(uuid, timings.healthCheckTimeoutMs),
        chainChanged$: (uuid) => {
            const provider = wallets.get(uuid)?.provider;
            return provider === undefined
                ? EMPTY
                : eip1193Event$(provider, 'chainChanged').pipe(map(chainIdOf));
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
        (): Observable<SwitchResult> =>
            walletInUseUuid$.pipe(
                take(1),
                switchMap((uuid) =>
                    runningConnection$.pipe(
                        take(1),
                        switchMap((running) =>
                            defer(() =>
                                granted.clientOf(uuid, running).request({
                                    method: 'wallet_switchEthereumChain',
                                    params: [{ chainId: toQuantity(expectedChainId) }],
                                })
                            ).pipe(
                                tap(() => switched$.next({ uuid, chain: expectedChain })),
                                switchMap(() => NEVER),
                                catchError((error: unknown) => of<SwitchResult>({ failed: error }))
                            )
                        )
                    )
                )
            )
    );

    // On each entry into `connecting`, the probe forced and then the chain checked, of the wallet in use, by its uuid.
    const { probeChecked$, chainChecked$ } = connectingChecks({
        state$,
        probe$: connectionProbe$,
        chain$,
        expectedChain,
        url$: () => walletInUseUuid$.pipe(take(1)),
    });
    // The wallet's `wrongNetwork` also carries why the last request to switch chain failed.
    const wrongNetworkData = { lastSwitchError: '' };

    const implementedConnection = EthereumWalletConnectionGraph.implement({
        ...pacedTransitions({
            granted,
            state$,
        }),
        ...connectionReadyOutcomesTransitions({
            connectionProbe$,
            chain$,
            expectedChain,
            state$,
            wrongNetworkData,
        }),
        ...wrongNetworkTransitions({
            chainChecked$,
            expectedChain,
            wrongNetworkData,
        }),
        ...connectionTransitions({
            probeChecked$,
            chainChecked$,
            expectedChain,
            readFailed$: connectionProbe$.pipe(
                switchMap((probe) => merge(transportFailureCheckStarted$(probe), probeFailedWhileOverwhelmed$(probe, state$)))
            ),
            networkWentOffline$: network.state$.pipe(filter(isNode('offline'))),
            networkCameOnline$: network.state$.pipe(filter(isNode('online'))),
            state$,
            timings,
        }),
        // The wallet's chain changing. While `ready`, a change is to another chain, which is `switchedToWrongNetwork`
        // instead.
        walletChangedChain: {
            $: () =>
                chainChangesWithinAttempt$.pipe(
                    withLatestFrom(state$),
                    filter(([on, state]) => !(state.node === 'ready' && onOtherChain(on, expectedChain))),
                    map(([on]) => on)
                ),
            next: () => ({ failedChecks: 0 }),
        },
        // The user swapped to another wallet in the wallet machine.
        walletSwapped: {
            $: () => walletInUse$.pipe(pairwise(), filter(isAnotherWallet)),
            next: () => ({ failedChecks: 0 }),
        },
        switchToExpectedChain: {
            $: () => switchToExpectedChain$,
            next: (_request, _dest, source) => ({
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
                    filter((result) => 'failed' in result),
                    filter((result) => !isSwitchDeclined(result))
                ),
            next: ({ failed }, _dest, source) => ({ ...source, lastSwitchError: messageOf(failed) }),
        },
        // A switch request left unanswered goes back to `wrongNetwork`, from where the app may ask again.
        switchTimedOut: {
            $: () => timer(switchTimeoutMs),
            next: (_timedOut, _dest, source) => ({
                url: source.url,
                found: source.found,
                expected: source.expected,
                failedChecks: source.failedChecks,
                lastSwitchError: `The wallet did not answer the request to switch chain within ${switchTimeoutMs} ms.`,
            }),
        },
        // The wallet in use disconnected from every chain, named by its uuid.
        walletDisconnected: {
            $: () =>
                walletInUseUuid$.pipe(
                    switchMap((uuid) => {
                        const provider = wallets.get(uuid)?.provider;
                        return provider === undefined ? EMPTY : eip1193Event$(provider, 'disconnect').pipe(map(() => uuid));
                    })
                ),
            next: (url) => ({
                url,
                failedChecks: 1,
                error: 'The wallet disconnected from every chain.',
            }),
        },
        walletConnected: {
            $: () =>
                walletProvider$.pipe(
                    switchMap((provider) => eip1193Event$(provider, 'connect'))
                ),
            next: () => ({ failedChecks: 0 }),
        },
    }).close();

    // The wallet's subscriptions go through its pool, one per wallet (by uuid). A session is each stretch the
    // connection serves requests: it ends when the connection leaves `ready` or `overwhelmed`, or the wallet
    // disconnects from every chain.
    let walletInUseUuid: string | undefined;
    const pooled = pooledClients(
        {
            providerOf: (machine) => (walletInUseUuid === undefined ? undefined : granted.clientOf(walletInUseUuid, machine)),
        },
        {
            url$: walletInUseUuid$,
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
    subscriptions.add(
        walletInUseUuid$.subscribe((uuid) => {
            walletInUseUuid = uuid;
        })
    );
    // The pool of a wallet that is no longer the one in use is released.
    subscriptions.add(
        walletInUseUuid$.pipe(pairwise()).subscribe(([left]) => pooled.release(left, `The wallet ${left} is no longer the one in use.`))
    );

    // The connection and its probe start together once the wallet machine first has a wallet in use: there is
    // nothing to connect through before. The probe checks the wallet in use, from every request sent to it, on the
    // connection's own turns; its test query asks the chain on its own, never joining an identical request, so its
    // answer answers it. The probe ends with the connection.
    const connection$ = new ReplaySubject<ReturnType<typeof startConnection>>(1);
    const startConnection = () => {
        const connectionProbe = createEthereumWalletConnectionProbeMachine({
            uuid$: walletInUseUuid$,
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
        const running = implementedConnection.start('connecting');
        runningConnection$.next(running);
        running.status$
            .pipe(
                filter((status) => status !== 'running'),
                take(1)
            )
            .subscribe(() => connectionProbe.stop());
        return Object.assign(running, {
            /** The connection's checks, each one shown as it happens. */
            connectionProbe,
            /** Each second's count of the requests through the wallet in use's grants, and the rate after it. */
            load$: walletInUseUuid$.pipe(switchMap((uuid) => granted.loadOf(uuid)), untilStopped(running)),
            /** Each second's measurements of the wallet in use's pool. */
            metrics$: walletInUseUuid$.pipe(switchMap((uuid) => pooled.metricsOf(uuid)), untilStopped(running)),
            /** The `only` subscriptions the wallet in use will not carry, as they change. */
            warnings$: walletInUseUuid$.pipe(switchMap((uuid) => pooled.warningsOf(uuid)), untilStopped(running)),
            /** Asks the wallet to switch to the expected chain, once, while on another chain. */
            switchToExpectedChain: () => switchToExpectedChain$.next(),
        });
    };
    const connectionStart = walletInUse$.pipe(take(1)).subscribe(() => connection$.next(startConnection()));

    // Asking the wallet in use to share an account, offered while it shares none.
    const accountShare = createWalletAccountShareMachine({
        askToShare$: (subscriber) =>
            walletInUseUuid$.pipe(
                take(1),
                switchMap((uuid) =>
                    defer(() => granted.clientOf(uuid, subscriber).request({ method: 'eth_requestAccounts' })).pipe(
                        map(accountsIn),
                        tap((accounts) => requested$.next({ uuid, accounts }))
                    )
                )
            ),
        accountsChanged$: walletProvider$.pipe(
            switchMap((provider) => eip1193Event$(provider, 'accountsChanged')),
            map(accountsIn)
        ),
        noAccountShared$: walletState$.pipe(
            filter(isNode('walletInUse')),
            switchMap(({ data }) => data.account$),
            map((account) => account === undefined),
            distinctUntilChanged()
        ),
        // The connection stops serving: `overwhelmed` still serves, at the rate its grants allow.
        walletLeftReady$: servesRequests$.pipe(filter((serves) => !serves)),
    });

    // Fresh ethers providers over the wallet, one per subscriber, on each entry into a node that serves requests
    // (`ready`, `overwhelmed`) from another node; `stillReady` and moving between the two keep them. A serving node's
    // `url` is the wallet's uuid.
    let serving:
        | { uuid: string; made: BrowserProvider[]; bySubscriber: WeakMap<RunningMachine, BrowserProvider> }
        | undefined;
    subscriptions.add(
        state$
            .pipe(
                map((state) => (state.node === 'ready' || state.node === 'overwhelmed' ? state.data.url : undefined)),
                distinctUntilChanged(),
                filter((uuid) => uuid !== undefined)
            )
            .subscribe((uuid) => {
                serving?.made.forEach((client) => client.destroy());
                serving = { uuid, made: [], bySubscriber: new WeakMap() };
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

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = walletMachine;
    const wallet = Object.assign(walletMachine, {
        chooseWallet: (uuid: string) => chooseWallet$.next(uuid),
        accountShare,
        connection$: connection$.asObservable(),
        // The connection and the account share follow the wallet machine's states, so they stop before it does.
        stop: () => {
            connectionStart.unsubscribe();
            connection$.pipe(take(1)).subscribe((connection) => connection.stop());
            connection$.complete();
            accountShare.stop();
            stop();
            serving?.made.forEach((client) => client.destroy());
            granted.close();
            pooled.close();
            subscriptions.unsubscribe();
        },
    });

    return {
        wallet,
        current,
        currentWalletProvider: (subscriber: RunningMachine): Eip1193EventProvider | undefined =>
            walletInUseUuid === undefined ? undefined : granted.clientOf(walletInUseUuid, subscriber),
        walletProvider$: grantedWalletProvider$,
        walletEvents$: walletProvider$.pipe(
            map(
                (provider): Eip1193Events => ({
                    on: (event, listener) => provider.on?.(event, listener),
                    removeListener: (event, listener) => provider.removeListener?.(event, listener),
                })
            )
        ),
        /** The wallet in use's uuid, as it changes: what its pool is for. */
        uuid$: walletInUseUuid$,
        /** The wallet in use's subscriptions, through its pool, on the machine's behalf. */
        subscriptionsOf: (uuid: string, machine: RunningMachine): WalletSubscriptions => pooled.clientOf(uuid, machine),
    };
}

/** The user's Ethereum wallet: its running wallet machine, and what the chain it is a transport of uses. */
export type EthereumWallet = ReturnType<typeof ethereumWallet>;

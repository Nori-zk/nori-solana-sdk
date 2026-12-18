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
import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { type RawClientSettings, type ConnectionLoad, grantedRawClients, type GrantedSend, type RequestResult } from '../../../connection/transport/http/grants2.js';
import { type HealthCheckTimings, resolveHealthCheckTimings } from '../../../connection/healthCheckTimings2.js';
import { isChainFound, onOtherChain } from '../../../connection/chain/chain2.js';
import { walletChain } from '../../../connection/chain/wallet2.js';
import { connectionReadyOutcomesTransitions } from '../../../connection/connectionReadyOutcomes.impl2.js';
import { connectingChecks, connectionTransitions, wrongNetworkTransitions } from '../../../connection/connection.impl2.js';
import { type ChannelClose } from '../../../connection/transport/websocket/channel2.js';
import { type TransportFailure } from '../../../connection/probe/check2.js';
import { createEthereumWalletConnectionProbeMachine } from './ethereumWalletProbe.impl2.js';
import { type ConnectionProbeMachine } from '../../../connection/probe/connectionProbe.impl2.js';
import { transportFailureCheckStarted$ } from '../../../connection/probe/connectionProbeOutcomes2.js';
import { type NetworkMachine } from '../../../connection/network.impl2.js';
import { pacedTransitions, probeFailedWhileOverwhelmed$ } from '../../../connection/pacedConnection.impl2.js';
import { pooledRawClients, type SeatPoolMetrics, type SeatWarning } from '../../../connection/transport/websocket/seatPool2.js';
import { type ProbedConnection, type TransportOnChain, type WalletTransport } from '../../../connection/transport/transport2.js';
import { type WalletSubscriptions, walletSubscriptionTransport } from './subscriptions2.js';
import {
    type Eip1193EventProvider,
    eip1193Event$,
    type Eip1193Events,
    LIMIT_EXCEEDED,
    requestErrorCode,
    USER_REJECTED_REQUEST,
} from '../../eip1193.js';
import { chainId$, chainIdOf } from '../../chainId.js';
import { EthereumWalletGraph, type WalletInfo } from './ethereumWallet2.js';
import { EthereumWalletConnectionGraph, type EthereumWalletConnectionState } from './ethereumWalletConnection2.js';
import { createWalletAccountShareMachine, type WalletAccountShare } from '../../../connection/transport/wallet/walletAccountShare.impl2.js';
import { isNode, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

/** A wallet as it announces itself (EIP-6963): who it is, and its provider. */
export interface WalletAnnouncement {
    info: WalletInfo;
    provider: Eip1193EventProvider;
}

/**
 * The legacy `window.ethereum`, offered when no wallet announces itself. Its uuid, `window.ethereum`, is not a UUID,
 * so its URI (`urn:uuid:window.ethereum`) is not a valid UUID URN; it is still unique, which is all its connection,
 * grants and pool need of it.
 */
const LEGACY_WALLET_INFO: WalletInfo = {
    uuid: 'window.ethereum',
    name: 'Browser wallet',
    icon: '',
    rdns: '',
};

/** The nodes the wallet's connection serves requests in, as nodes of its graph. */
const SERVING_NODES: readonly EthereumWalletConnectionState['node'][] = ['ready', 'overwhelmed'];

/**
 * A wallet's URI: its uuid (EIP-6963) as a URN (RFC 9562), what its connection, grants and pool know it by.
 *
 * @param uuid The wallet's uuid.
 * @returns The wallet's URI.
 */
const walletUri = (uuid: string): string => `urn:uuid:${uuid}`;

/**
 * The expected chain, how long to search for wallets, and timings.
 *
 * @template TChainId The expected chain.
 */
export interface EthereumWalletOptions<TChainId extends bigint = bigint> extends HealthCheckTimings {
    /** The chain the proof request queue lives on. */
    expectedChainId: TChainId;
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

/** The accounts one of our `eth_requestAccounts` was answered with, by the wallet it went to. */
interface RequestedAccounts {
    uri: string;
    accounts: readonly string[];
}

/** A switch request of ours that succeeded: the wallet, and the chain it is now on. */
interface SwitchedChain {
    uri: string;
    chain: string;
}

/** The ethers clients made over the wallet's raw client while its connection serves: the wallet, every one made, and each tenant machine's. */
interface ServingClients {
    uri: string;
    made: BrowserProvider[];
    byTenantMachine: WeakMap<RunningMachine, BrowserProvider>;
}

/**
 * Whether the user declined to switch chain.
 *
 * @param result How the switch request came back.
 * @returns `true` when it was declined.
 */
const isSwitchDeclined = (result: SwitchResult) => 'failed' in result && requestErrorCode(result.failed) === USER_REJECTED_REQUEST;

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
function isWalletAnnouncement(event: Event): event is CustomEvent<WalletAnnouncement> {
    if (typeof CustomEvent === 'undefined' || !(event instanceof CustomEvent)) return false;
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
    return typeof EventTarget !== 'undefined' && target instanceof EventTarget ? target : undefined;
}

/**
 * Wallets announcing themselves on `walletEvents` (EIP-6963
 * `eip6963:announceProvider`).
 *
 * @param walletEvents Where wallets announce themselves.
 * @returns Each valid announcement, as it arrives.
 */
function walletAnnouncement$(walletEvents: EventTarget): Observable<WalletAnnouncement> {
    return fromEvent(walletEvents, 'eip6963:announceProvider').pipe(
        filter(isWalletAnnouncement),
        map((event) => event.detail)
    );
}

/**
 * The wallet's raw client, of EIP-1193 shape, over the provider it announced: every request goes through the grants
 * (`send$`), and its events are the wallet's own. EIP-1193 requests return a promise, so the grants' answer becomes
 * one here.
 *
 * @param provider The provider the wallet announced.
 * @param send$ Sends a request on its tenant machine's turn.
 * @returns The raw client, its requests on the tenant machine's turns.
 */
function grantedRawClient(provider: Eip1193EventProvider, send$: GrantedSend<unknown>): Eip1193EventProvider {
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
const turnedAway = (result: RequestResult<unknown>): boolean => 'failed' in result && requestErrorCode(result.failed) === LIMIT_EXCEEDED;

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

/** The running connection of the wallet in use, with its probe, its grants' load, its pool's measurements, and the switch control. */
export interface EthereumWalletConnection
    extends ProbedConnection<typeof EthereumWalletConnectionGraph.nodes, typeof EthereumWalletConnectionGraph.edges> {
    /** Each second's count of the requests through the wallet in use's grants, and the rate after it. */
    load$: Observable<ConnectionLoad>;
    /** Each second's measurements of the wallet in use's pool. */
    metrics$: Observable<SeatPoolMetrics>;
    /** The `only` subscriptions the wallet in use will not carry, as they change. */
    warnings$: Observable<SeatWarning>;
    /** Asks the wallet to switch to the expected chain, once, while on another chain. */
    switchToExpectedChain: () => void;
}

/** The running wallet machine, with its controls and the machines it owns. */
export interface EthereumWalletMachine extends RunningMachineSet<typeof EthereumWalletGraph.nodes, typeof EthereumWalletGraph.edges> {
    /** Picks one of several wallets while choosing, or swaps to another while one is in use. */
    chooseWallet: (uuid: string) => void;
    /** The running machine asking the wallet in use to share an account. */
    accountShare: WalletAccountShare;
    /** The running connection machine, once the wallet machine first has a wallet in use. */
    connection$: Observable<EthereumWalletConnection>;
}

/**
 * The user's Ethereum wallet transport: its running wallet machine, its connection once chosen, and what the chain it is a transport of uses.
 *
 * @template TChainId The expected chain.
 */
export interface EthereumWallet<TChainId extends bigint = bigint>
    extends WalletTransport<
            typeof EthereumWalletConnectionGraph.nodes,
            typeof EthereumWalletConnectionGraph.edges,
            EthereumWalletConnection,
            Eip1193EventProvider,
            EthereumProvider
        >,
        TransportOnChain<TChainId> {
    /** The running wallet machine. */
    wallet: EthereumWalletMachine;
    /** The wallet in use's events alone. */
    walletEvents$: Observable<Eip1193Events>;
    /** The wallet in use's URI, as it changes: what its pool is for. */
    uri$: Observable<string>;
    /**
     * The wallet in use's subscriptions for the tenant machine, each through the wallet's pool, once a wallet is in
     * use, and each wallet put in use after: what Ethereum's chain changes subscribe through.
     */
    subscriptions$(tenantMachine: RunningMachine): Observable<WalletSubscriptions>;
}

/**
 * Opens the user's Ethereum wallet. The wallet machine (`EthereumWalletGraph`) finds the user's wallets and settles
 * which one the app uses, with the account it shares, and owns the two machines that need a wallet in use:
 *
 * - its connection (`EthereumWalletConnectionGraph`), started with its probe once the wallet machine first has a
 *   wallet in use: it follows which chain that wallet is on and checks that reads through it work, and connects
 *   again on each swap;
 * - asking the wallet in use to share an account (`WalletAccountShareGraph`).
 *
 * The wallet's raw client, of EIP-1193 shape, goes through its grants (`grantedRawClients`), kept per wallet: every
 * request through it takes a turn from them. Its ethers client is made over the raw client afresh each time the
 * connection comes to serve requests (ethers caches the network it detected and fails every call after a change).
 * Every subscription through the wallet goes through the
 * wallet's pool (`pooledRawClients`), one per wallet: it seats them, makes them again each time the connection comes to
 * serve, and cuts them when the wallet refuses a subscribe for too many requests.
 *
 * @param options The expected chain, how long to search for wallets, and timings.
 * @param network The running network machine the connection follows.
 * @param networkConnectionProbe The network's connection probe: whether the internet is up.
 * @param chainPosition$ Ethereum's current block, from its clock, which each subscription's lag is measured against.
 * @returns The wallet transport (`WalletTransport`):
 *   - `connection$`: the running connection machine, once the wallet machine first has a wallet in use, with its
 *     `connectionProbe`, its grants' `load$`, its pool's `metrics$` and `warnings$`, and `switchToExpectedChain()`;
 *   - `stop()`: stops the wallet machine, the account share, the connection and its probe, and the grants and the pool;
 *   - `wallet`: the running wallet machine, with `chooseWallet(uuid)`, `accountShare` and `connection$`;
 *   - `expectedChain`: the expected chain;
 *   - For the chain the wallet is a transport of:
 *     - `rawClient$(tenantMachine)`: the raw client, of EIP-1193 shape, its requests on the tenant machine's turns,
 *       once a wallet is in use, and each wallet put in use after;
 *     - `client$(tenantMachine)`: the ethers client over the raw client, made afresh on each entry into `ready` or
 *       `overwhelmed`;
 *     - `subscriptions$(tenantMachine)`: the wallet in use's subscriptions, through its pool;
 *     - `walletEvents$`: the wallet in use's events alone;
 *     - `uri$`: the wallet in use's URI.
 */
export function ethereumWallet<TChainId extends bigint>(
    options: EthereumWalletOptions<TChainId>,
    network: NetworkMachine,
    networkConnectionProbe: ConnectionProbeMachine,
    chainPosition$: Observable<bigint>
): EthereumWallet<TChainId> {
    const {
        expectedChainId,
        walletSearchMs = 500,
        switchTimeoutMs = 60_000,
        walletEvents = browserWindow(),
        injectedProvider = (globalThis as { ethereum?: Eip1193EventProvider }).ethereum,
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

    // Every wallet that has announced itself, by URI, each one as it does, and all of them as the list grows.
    const wallets = new Map<string, WalletAnnouncement>();
    const announced$ = new Subject<WalletAnnouncement>();
    const walletList$ = new ReplaySubject<WalletInfo[]>(1);
    walletList$.next([]);
    const addWallet = (announcement: WalletAnnouncement): void => {
        wallets.set(walletUri(announcement.info.uuid), announcement);
        walletList$.next([...wallets.values()].map(({ info }) => info));
    };
    const subscriptions = new Subscription();
    subscriptions.add(
        (walletEvents ? walletAnnouncement$(walletEvents) : EMPTY).subscribe((announcement) => {
            if (wallets.has(walletUri(announcement.info.uuid))) return;
            addWallet(announcement);
            announced$.next(announcement);
        })
    );
    // Ask every installed wallet to announce itself (EIP-6963).
    walletEvents?.dispatchEvent(new Event('eip6963:requestProvider'));

    // The wallet machine stopping, which ends every stream its nodes hand out.
    const walletStopped$ = walletStarted$.pipe(
        switchMap((walletMachine) => walletMachine.status$),
        filter((status) => status !== 'running')
    );

    // The wallet in use, from the wallet machine's `walletInUse`.
    const walletInUse$ = walletState$.pipe(
        filter(isNode('walletInUse')),
        map(({ data }) => data.wallet),
        filter((wallet) => wallets.has(walletUri(wallet.uuid))),
        distinctUntilChanged((last, next) => last.uuid === next.uuid),
        share({
            connector: () => new ReplaySubject(1),
            resetOnRefCountZero: false,
        })
    );
    const walletInUseUri$ = walletInUse$.pipe(map(({ uuid }) => walletUri(uuid)));
    // The wallet in use's provider: its events, and what its requests go to through the grants.
    const walletProvider$ = walletInUseUri$.pipe(
        map((uri) => wallets.get(uri)?.provider),
        filter((provider) => provider !== undefined)
    );
    // Every request through a wallet takes a turn from its grants, which follow the wallet in use: one raw client per
    // wallet (by URI) and tenant machine.
    const granted = grantedRawClients(
        {
            createRawClient: (uri, send$) => {
                const announcement = wallets.get(uri);
                if (announcement === undefined) throw new Error(`No wallet announced itself as ${uri}.`);
                return grantedRawClient(announcement.provider, send$);
            },
            turnedAway,
            reachedEndpoint: walletAnswered,
        },
        walletInUseUri$,
        options.quietSecondsToLift
    );

    // The search's three outcome edges share one look at what announced
    // itself in time; the legacy wallet counts only when none did.
    const search$ = timer(walletSearchMs).pipe(
        map(() => {
            const found = [...wallets.values()];
            const legacy = found.length === 0 && injectedProvider ? { info: LEGACY_WALLET_INFO, provider: injectedProvider } : undefined;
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
    const requested$ = new Subject<RequestedAccounts>();

    /**
     * The account a wallet shares with the app: asked (`eth_accounts`, which never prompts the user) on the wallet
     * machine's turn each time the connection comes to serve requests, then each `accountsChanged` and each of our
     * asks it answers. A failed ask
     * is the connection's: its grants take it as evidence, its probe takes the connection out of `ready`, and the
     * account is asked again the next time the connection serves.
     *
     * @param uri The wallet's URI.
     * @returns The account's address, or `undefined` while the wallet shares none, as it changes.
     */
    const account$ = (uri: string): Observable<string | undefined> =>
        merge(
            servesRequests$.pipe(
                filter((serves) => serves),
                switchMap(() => walletStarted$.pipe(take(1))),
                switchMap((walletMachine) => granted.rawClient$(walletMachine).pipe(take(1))),
                switchMap((rawClient) => {
                    const asked$ = defer(() => rawClient.request({ method: 'eth_accounts' })).pipe(
                        map((answer) => ({ answered: accountsIn(answer) })),
                        catchError((error: unknown) => of({ failed: error })),
                        filter(isAnswered),
                        map(({ answered }) => sharedAccount(answered))
                    );
                    const changed$ = eip1193Event$(rawClient, 'accountsChanged').pipe(map(accountsIn), map(sharedAccount));
                    return merge(asked$, changed$);
                })
            ),
            // The user answers the prompt in the wallet, with the connection up or down.
            requested$.pipe(
                filter((requested) => requested.uri === uri),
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
        account$: account$(walletUri(wallet.uuid)).pipe(takeUntil(walletStopped$), share({ connector: () => new ReplaySubject(1), resetOnRefCountZero: false })),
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
                    map((uuid) => wallets.get(walletUri(uuid))?.info),
                    filter((info) => info !== undefined)
                ),
            next: walletInUseData,
        },
    })
        .close()
        .start('lookingForWallets');
    walletStarted$.next(walletMachine);

    /**
     * The wallet in use asked for its chain (`eth_chainId`), on the connection machine's turns; each request times out
     * from when it is sent.
     *
     * @param settings How long a request may go unanswered once sent, and whether it may join an identical request already sent.
     * @returns The chain id, once; errors when the wallet does not answer.
     */
    const askChain = (settings: RawClientSettings): Observable<string> =>
        runningConnection$.pipe(
            take(1),
            switchMap((running) => granted.rawClient$(running, settings).pipe(take(1))),
            switchMap((rawClient) => chainId$((method) => defer(() => rawClient.request({ method }))))
        );
    // Each switch request of ours that succeeds: the wallet is on the chain it was asked to switch to.
    const switched$ = new Subject<SwitchedChain>();
    // The wallet's chain, driven by each attempt to connect, each entry into `connecting`, named by the wallet's URI as
    // the connection names it: asked until it answers, then each `chainChanged`, and each switch of ours that succeeds;
    // with its changes within each attempt.
    const { chain$, changes$: chainChangesWithinAttempt$ } = walletChain({
        attempt$: state$.pipe(
            filter(isNode('connecting')),
            switchMap(() => walletInUseUri$.pipe(take(1))),
            map((uri) => ({ id: uri, uri }))
        ),
        probe$: connectionProbe$,
        ask: () => askChain({ timeoutMs: timings.healthCheckTimeoutMs }),
        chainChanged$: (uri) => {
            const provider = wallets.get(uri)?.provider;
            return provider === undefined ? EMPTY : eip1193Event$(provider, 'chainChanged').pipe(map(chainIdOf));
        },
        switched$: (uri) =>
            switched$.pipe(
                filter((switched) => switched.uri === uri),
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
            walletInUseUri$.pipe(
                take(1),
                switchMap((uri) =>
                    runningConnection$.pipe(
                        take(1),
                        switchMap((running) => granted.rawClient$(running).pipe(take(1))),
                        switchMap((rawClient) =>
                            defer(() =>
                                rawClient.request({
                                    method: 'wallet_switchEthereumChain',
                                    params: [{ chainId: toQuantity(expectedChainId) }],
                                })
                            ).pipe(
                                tap(() => switched$.next({ uri, chain: expectedChain })),
                                switchMap(() => NEVER),
                                catchError((error: unknown) => of<SwitchResult>({ failed: error }))
                            )
                        )
                    )
                )
            )
    );

    // On each entry into `connecting`, the probe forced and then the chain checked, of the wallet in use, by its URI.
    const { probeChecked$, chainChecked$ } = connectingChecks({
        state$,
        probe$: connectionProbe$,
        chain$,
        expectedChain,
        uri$: () => walletInUseUri$.pipe(take(1)),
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
                    filter(([on, state]) => !(state.node === 'ready' && isChainFound(on) && onOtherChain(on, expectedChain))),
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
                uri: source.uri,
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
                uri: source.uri,
                found: source.found,
                expected: source.expected,
                failedChecks: source.failedChecks,
                lastSwitchError: `The wallet did not answer the request to switch chain within ${switchTimeoutMs} ms.`,
            }),
        },
        // The wallet in use disconnected from every chain, named by its URI.
        walletDisconnected: {
            $: () =>
                walletInUseUri$.pipe(
                    switchMap((uri) => {
                        const provider = wallets.get(uri)?.provider;
                        return provider === undefined ? EMPTY : eip1193Event$(provider, 'disconnect').pipe(map(() => uri));
                    })
                ),
            next: (uri) => ({
                uri,
                failedChecks: 1,
                error: 'The wallet disconnected from every chain.',
            }),
        },
        walletConnected: {
            $: () => walletProvider$.pipe(switchMap((provider) => eip1193Event$(provider, 'connect'))),
            next: () => ({ failedChecks: 0 }),
        },
    }).close();

    // The wallet's subscriptions go through its pool, one per wallet (by URI). A session is each stretch the
    // connection serves requests: it ends when the connection leaves `ready` or `overwhelmed`, or the wallet
    // disconnects from every chain.
    const pooled = pooledRawClients(
        { rawClient$: granted.rawClient$ },
        {
            uri$: walletInUseUri$,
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
    // The pool of a wallet that is no longer the one in use is released.
    subscriptions.add(
        walletInUseUri$.pipe(pairwise()).subscribe(([left]) => pooled.release(left, `The wallet ${left} is no longer the one in use.`))
    );

    // The connection and its probe start together once the wallet machine first has a wallet in use: there is
    // nothing to connect through before. The probe checks the wallet in use, from every request sent to it, on the
    // connection's own turns; its test query asks the chain on its own, never joining an identical request, so its
    // answer answers it. The probe ends with the connection.
    const connection$ = new ReplaySubject<EthereumWalletConnection>(1);
    const startConnection = (): EthereumWalletConnection => {
        const connectionProbe = createEthereumWalletConnectionProbeMachine({
            uri$: walletInUseUri$,
            reachabilityEvidence: granted.reachabilityEvidence,
            disconnected$: walletProvider$.pipe(
                switchMap((provider) => eip1193Event$(provider, 'disconnect')),
                map((): TransportFailure => ({ reason: 'The wallet disconnected from every chain.', code: 4900 }))
            ),
            testQuery: (timeoutMs) => askChain({ timeoutMs, joinsIdenticalRequests: false }),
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
            load$: granted.load$.pipe(untilStopped(running)),
            /** Each second's measurements of the wallet in use's pool. */
            metrics$: pooled.metrics$.pipe(untilStopped(running)),
            /** The `only` subscriptions the wallet in use will not carry, as they change. */
            warnings$: pooled.warnings$.pipe(untilStopped(running)),
            /** Asks the wallet to switch to the expected chain, once, while on another chain. */
            switchToExpectedChain: () => switchToExpectedChain$.next(),
        });
    };
    const connectionStart = walletInUse$.pipe(take(1)).subscribe(() => connection$.next(startConnection()));

    // Asking the wallet in use to share an account, offered while it shares none.
    const accountShare = createWalletAccountShareMachine({
        askToShare$: (tenantMachine) =>
            walletInUseUri$.pipe(
                take(1),
                switchMap((uri) =>
                    granted.rawClient$(tenantMachine).pipe(
                        take(1),
                        switchMap((rawClient) => defer(() => rawClient.request({ method: 'eth_requestAccounts' }))),
                        map(accountsIn),
                        tap((accounts) => requested$.next({ uri, accounts }))
                    )
                )
            ),
        isDeclined: ({ failed }) => requestErrorCode(failed) === USER_REJECTED_REQUEST,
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

    // Fresh ethers clients over the wallet's raw client, one per tenant machine, on each entry into a node that serves requests
    // (`ready`, `overwhelmed`) from another node; `stillReady` and moving between the two keep them. A serving node's
    // `uri` is the wallet's URI.
    let serving: ServingClients | undefined;
    subscriptions.add(
        state$
            .pipe(
                map((state) => (state.node === 'ready' || state.node === 'overwhelmed' ? state.data.uri : undefined)),
                distinctUntilChanged(),
                filter((uri) => uri !== undefined)
            )
            .subscribe((uri) => {
                serving?.made.forEach((client) => client.destroy());
                serving = { uri, made: [], byTenantMachine: new WeakMap() };
            })
    );

    /**
     * The wallet in use's raw client for the tenant machine, every request of which takes the tenant machine's turn.
     * The wallet answers some requests itself (sharing an account, signing, switching chain), so it is given whenever a
     * wallet is in use, whether or not the connection serves.
     *
     * @param tenantMachine The machine the requests are for.
     * @returns The raw client, once a wallet is in use, and each wallet put in use after.
     */
    const rawClient$ = (tenantMachine: RunningMachine): Observable<Eip1193EventProvider> => granted.rawClient$(tenantMachine);

    /**
     * The tenant machine's ethers client over the wallet's raw client, every request of which takes the tenant
     * machine's turn; made afresh on each entry into a node that serves requests.
     *
     * @param tenantMachine The machine the requests are for.
     * @returns The client, each time the connection is `ready` or `overwhelmed`.
     */
    const client$ = (tenantMachine: RunningMachine): Observable<EthereumProvider> =>
        state$.pipe(
            filter((state) => SERVING_NODES.includes(state.node)),
            switchMap(() => rawClient$(tenantMachine).pipe(take(1))),
            map((rawClient) => {
                const made = serving?.byTenantMachine.get(tenantMachine);
                if (made !== undefined) return made;
                const client = new BrowserProvider(rawClient);
                serving?.made.push(client);
                serving?.byTenantMachine.set(tenantMachine, client);
                return client;
            })
        );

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
            granted.stop();
            pooled.stop();
            subscriptions.unsubscribe();
        },
    });

    return {
        connection$: connection$.asObservable(),
        stop: () => wallet.stop(),
        wallet,
        expectedChain: expectedChainId,
        rawClient$,
        client$,
        subscriptions$: (tenantMachine: RunningMachine): Observable<WalletSubscriptions> => pooled.rawClient$(tenantMachine),
        walletEvents$: walletProvider$.pipe(
            map(
                (provider): Eip1193Events => ({
                    on: (event, listener) => provider.on?.(event, listener),
                    removeListener: (event, listener) => provider.removeListener?.(event, listener),
                })
            )
        ),
        uri$: walletInUseUri$,
    } satisfies EthereumWallet<TChainId>;
}

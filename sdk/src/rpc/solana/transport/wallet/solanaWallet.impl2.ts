import { type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import { untilStopped } from '@yaw-rx/ystate/operators';
import { isNode } from '@yaw-rx/ystate/selectors';
import { address, getTransactionEncoder, signatureBytes, type TransactionSendingSigner } from '@solana/kit';
import {
    catchError,
    combineLatest,
    defer,
    distinctUntilChanged,
    EMPTY,
    filter,
    map,
    merge,
    NEVER,
    Observable,
    of,
    ReplaySubject,
    pairwise,
    share,
    Subject,
    Subscription,
    switchMap,
    take,
    takeUntil,
    tap,
    throwError,
    timer,
    withLatestFrom,
} from 'rxjs';
import { SOLANA_NETWORKS } from '../../../../chains/solana.const.js';
import { currentNode$ } from '../../../../utils/machines.js';
import { type ChainOn, isChainFound, onChain, onOtherChain } from '../../../connection/chain/chain2.js';
import { walletChain } from '../../../connection/chain/wallet2.js';
import { connectingChecks, connectionTransitions, wrongNetworkTransitions } from '../../../connection/connection.impl2.js';
import { connectionReadyOutcomesTransitions } from '../../../connection/connectionReadyOutcomes.impl2.js';
import { type HealthCheckTimings, resolveHealthCheckTimings } from '../../../connection/healthCheckTimings2.js';
import { type NetworkMachine } from '../../../connection/network.impl2.js';
import { pacedTransitions, probeFailedWhileOverwhelmed$ } from '../../../connection/pacedConnection.impl2.js';
import { type ConnectionProbeMachine } from '../../../connection/probe/connectionProbe.impl2.js';
import { transportFailureCheckStarted$ } from '../../../connection/probe/connectionProbeOutcomes2.js';
import {
    type ConnectionLoad,
    grantedRawClients,
    type GrantedSend,
    type RequestResult,
    TOO_MANY_REQUESTS,
} from '../../../connection/transport/http/grants2.js';
import { type ProbedConnection, type TransportOnChain, type WalletTransport } from '../../../connection/transport/transport2.js';
import { createWalletAccountShareMachine, type WalletAccountShare } from '../../../connection/transport/wallet/walletAccountShare.impl2.js';
import { requestErrorCode, USER_REJECTED_REQUEST } from '../../../eth/eip1193.js';
import { browserWindow } from '../../../eth/transport/wallet/ethereumWallet.impl2.js';
import { SolanaWalletGraph, type SolanaWalletInfo } from './solanaWallet2.js';
import { SolanaWalletConnectionGraph, type SolanaWalletConnectionState } from './solanaWalletConnection2.js';
import { createSolanaWalletConnectionProbeMachine } from './solanaWalletProbe.impl2.js';

/** An account a wallet shares (Wallet Standard `WalletAccount`). */
export interface StandardWalletAccount {
    address: string;
    publicKey: Uint8Array;
    chains: readonly string[];
    features: readonly string[];
}

/** A wallet as it registers itself (Wallet Standard `Wallet`). */
export interface StandardWallet {
    name: string;
    icon: string;
    chains: readonly string[];
    features: Readonly<Record<string, unknown>>;
    accounts: readonly StandardWalletAccount[];
}

/** `standard:connect`: the accounts the wallet shares, asking the user unless silent. */
interface ConnectFeature {
    connect(input?: { silent?: boolean }): Promise<{ accounts: readonly StandardWalletAccount[] }>;
}

/** `standard:disconnect`: stops sharing the accounts. */
interface DisconnectFeature {
    disconnect(): Promise<void>;
}

/** What a wallet's `change` event says changed. */
export interface WalletChange {
    chains?: readonly string[];
    features?: unknown;
    accounts?: readonly StandardWalletAccount[];
}

/** `standard:events`: the wallet's `change` event. */
interface EventsFeature {
    on(event: 'change', listener: (properties: WalletChange) => void): () => void;
}

/** One transaction a wallet is asked to sign and send: the account that signs, the chain, and the transaction. */
type SignAndSendInput = { account: StandardWalletAccount; chain: string; transaction: Uint8Array };

/** `solana:signAndSendTransaction`: signs each transaction with an account and sends it on a chain. */
export interface SignAndSendFeature {
    signAndSendTransaction(...inputs: SignAndSendInput[]): Promise<readonly { signature: Uint8Array }[]>;
}

/** What a wallet answers a sign and send with: each transaction's signature. */
type SignAndSendOutput = Awaited<ReturnType<SignAndSendFeature['signAndSendTransaction']>>;

/** The nodes the wallet's connection serves requests in, as nodes of its graph. */
const SERVING_NODES: readonly SolanaWalletConnectionState['node'][] = ['ready', 'overwhelmed'];

/** Whether a value is an object whose fields can be read. */
const isRecord = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null;

/**
 * Whether a registered wallet is one as the Wallet Standard describes it.
 * Wallets are third-party extensions, so they are checked, not assumed.
 *
 * @param value What registered itself.
 * @returns `true` for a wallet.
 */
const isStandardWallet = (value: unknown): value is StandardWallet =>
    isRecord(value) &&
    typeof value.name === 'string' &&
    typeof value.icon === 'string' &&
    Array.isArray(value.chains) &&
    isRecord(value.features) &&
    Array.isArray(value.accounts);

/**
 * Whether a wallet offers a feature with a method.
 *
 * @param wallet The wallet.
 * @param name The feature.
 * @param method The method the feature has.
 * @returns `true` when it does.
 */
const offers = (wallet: StandardWallet, name: string, method: string): boolean => {
    const feature = wallet.features[name];
    return isRecord(feature) && typeof feature[method] === 'function';
};

const isConnectFeature = (feature: unknown): feature is ConnectFeature =>
    isRecord(feature) && typeof feature.connect === 'function';
const isDisconnectFeature = (feature: unknown): feature is DisconnectFeature =>
    isRecord(feature) && typeof feature.disconnect === 'function';
const isEventsFeature = (feature: unknown): feature is EventsFeature => isRecord(feature) && typeof feature.on === 'function';
const isSignAndSendFeature = (feature: unknown): feature is SignAndSendFeature =>
    isRecord(feature) && typeof feature.signAndSendTransaction === 'function';

/**
 * Whether the wallet in use is another wallet than the one before it.
 *
 * @param wallets The wallet in use before, and now.
 * @returns `true` when it is another wallet.
 */
const isAnotherWallet = ([previous, next]: [StandardWallet, StandardWallet]): boolean => previous.name !== next.name;

/**
 * A wallet's URI: its name, unique among the registered wallets (Wallet Standard), as a URN; what its connection,
 * grants and pool know it by. The Wallet Standard gives a wallet no identifier but its name, and `wallet-standard` is
 * no registered URN namespace; the URN is still unique, which is all its connection and grants need of it.
 *
 * @param name The wallet's name.
 * @returns The wallet's URI.
 */
const walletUri = (name: string): string => `urn:wallet-standard:${encodeURIComponent(name)}`;

/**
 * Wallets registering themselves on `walletEvents` (Wallet Standard): each
 * one already loaded, answering `wallet-standard:app-ready`, and each one
 * loading later, through `wallet-standard:register-wallet`.
 *
 * @param walletEvents Where wallets register themselves.
 * @returns Each valid wallet, as it registers.
 */
function registeredWallet$(walletEvents: EventTarget): Observable<StandardWallet> {
    return new Observable<StandardWallet>((subscriber) => {
        // Registering returns how to unregister; a registered wallet stays known for the page's life.
        const register = (...wallets: unknown[]): (() => void) => {
            for (const wallet of wallets) if (isStandardWallet(wallet)) subscriber.next(wallet);
            return (): void => undefined;
        };
        const onRegister = (event: Event) => {
            if (typeof CustomEvent !== 'undefined' && event instanceof CustomEvent && typeof event.detail === 'function')
                event.detail({ register });
        };
        walletEvents.addEventListener('wallet-standard:register-wallet', onRegister);
        walletEvents.dispatchEvent(new CustomEvent('wallet-standard:app-ready', { detail: { register } }));
        return () => walletEvents.removeEventListener('wallet-standard:register-wallet', onRegister);
    });
}

/**
 * A wallet's `change` events.
 *
 * @param wallet The wallet.
 * @returns Each change, while subscribed; nothing from a wallet without events.
 */
const walletChange$ = (wallet: StandardWallet): Observable<WalletChange> => {
    const events = wallet.features['standard:events'];
    return isEventsFeature(events)
        ? new Observable<WalletChange>((subscriber) => events.on('change', (change) => subscriber.next(change)))
        : EMPTY;
};

/**
 * A wallet's `solana:signAndSendTransaction` whose every call goes through the grants (`send$`): the wallet signs
 * and sends each transaction on the tenant machine's turn.
 *
 * @param feature The wallet's feature.
 * @param send$ Sends a request on its tenant machine's turn.
 * @returns The feature, its calls on the tenant machine's turns.
 */
const grantedSignAndSend = (feature: SignAndSendFeature, send$: GrantedSend<SignAndSendOutput>): SignAndSendFeature => ({
    signAndSendTransaction: (...inputs) =>
        new Promise((resolve, reject) => {
            send$(() => defer(() => feature.signAndSendTransaction(...inputs))).subscribe({ next: resolve, error: reject });
        }),
});

/**
 * Whether the wallet turned a sign and send away for too many requests: its error carries the HTTP status the
 * wallet's RPC answered with, 429.
 *
 * @param result How the sign and send came back.
 * @returns `true` when it was turned away.
 */
// CHECKME: no standard says how a Solana wallet reports too many requests; code 429 is a guess, to be checked
// against real wallets (Phantom, Solflare, Backpack).
const turnedAway = (result: RequestResult<SignAndSendOutput>): boolean =>
    'failed' in result && requestErrorCode(result.failed) === TOO_MANY_REQUESTS;

/**
 * Whether the wallet answered a sign and send: with signatures, or with an error carrying a code (the user saying
 * no included). A failure with no code is no answer.
 *
 * @param result How the sign and send came back.
 * @returns `true` when the wallet answered.
 */
const walletAnswered = (result: RequestResult<SignAndSendOutput>): boolean =>
    'answered' in result || requestErrorCode(result.failed) !== undefined;

/**
 * The cluster's genesis hash, how long to search for wallets, where they register, and timings.
 *
 * @template TGenesisHash The cluster's genesis hash.
 */
export interface SolanaWalletOptions<TGenesisHash extends string = string> extends HealthCheckTimings {
    /** The cluster's genesis hash: the chain the wallet signs and sends on. */
    expectedGenesisHash: TGenesisHash;
    /** How long to wait for wallets to register themselves, in ms (default: 500). */
    walletSearchMs?: number;
    /**
     * Where wallets register themselves (Wallet Standard); the window by
     * default. Outside a browser, with none given, no wallet can register.
     */
    walletEvents?: EventTarget;
}

/** The running connection of the wallet in use, with its probe and its grants' load. */
export interface SolanaWalletConnection
    extends ProbedConnection<typeof SolanaWalletConnectionGraph.nodes, typeof SolanaWalletConnectionGraph.edges> {
    /** Each second's count of the sign and sends through the wallet in use's grants, and the rate after it. */
    load$: Observable<ConnectionLoad>;
}

/** The running wallet machine, with its controls and the machines it owns. */
export interface SolanaWalletMachine extends RunningMachineSet<typeof SolanaWalletGraph.nodes, typeof SolanaWalletGraph.edges> {
    /** Picks one of several wallets while choosing, or swaps to another while one is in use. */
    chooseWallet: (name: string) => void;
    /** Asks the wallet in use to stop sharing its accounts (`standard:disconnect`). */
    disconnect: () => void;
    /** The running machine asking the wallet in use to share an account. */
    accountShare: WalletAccountShare;
    /** The running connection machine, once the wallet machine first has a wallet in use. */
    connection$: Observable<SolanaWalletConnection>;
}

/**
 * The user's Solana wallet transport: its running wallet machine, its connection once chosen, its raw client (the
 * granted sign and send) and its client (a sending signer over the account it shares).
 *
 * @template TGenesisHash The expected chain: the cluster's genesis hash.
 */
export interface SolanaWallet<TGenesisHash extends string = string>
    extends WalletTransport<
            typeof SolanaWalletConnectionGraph.nodes,
            typeof SolanaWalletConnectionGraph.edges,
            SolanaWalletConnection,
            SignAndSendFeature,
            TransactionSendingSigner
        >,
        TransportOnChain<TGenesisHash> {
    /** The running wallet machine. */
    wallet: SolanaWalletMachine;
    /**
     * Whether the wallet can sign and send, as it changes: while its connection serves (`overwhelmed` still takes
     * sends, at the rate its grants allow) and it shares an account on the cluster's chain.
     */
    usable$: Observable<boolean>;
}

/**
 * Opens the user's Solana wallet. The wallet machine (`SolanaWalletGraph`) finds the user's wallets and settles
 * which one the app uses, with the account it shares on the cluster's chain, and owns the two machines that need a
 * wallet in use:
 *
 * - its connection (`SolanaWalletConnectionGraph`), started with its probe once the wallet machine first has a
 *   wallet in use: it follows whether that wallet lists the cluster's chain and can sign and send, and connects
 *   again on each swap;
 * - asking the wallet in use to share an account (`WalletAccountShareGraph`), with `standard:connect`.
 *
 * Every sign and send through the wallet takes a turn from its grants (`grantedRawClients`), kept per wallet. The
 * cluster's chain is its genesis hash: a Wallet Standard chain is the genesis hash `SOLANA_NETWORKS` gives it, and
 * `solana:localnet` is the expected genesis hash when that is no public cluster's.
 *
 * @param options The cluster's genesis hash, how long to search for wallets, where they register, and timings.
 * @param network The running network machine the connection follows.
 * @returns The wallet transport (`WalletTransport`):
 *   - `wallet`: the running wallet machine, with:
 *     - `chooseWallet(name)`: picks one of several wallets while choosing, or swaps to another while one is in use;
 *     - `disconnect()`: asks the wallet in use to stop sharing its accounts (`standard:disconnect`);
 *     - `accountShare`: the running machine asking the wallet in use to share an account, with `shareAccount()`;
 *     - `connection$`: the running connection machine, once the wallet machine first has a wallet in use, with its
 *       `connectionProbe` and its grants' `load$`;
 *     - `stop()`: stops it, the account share, the connection and its probe, and the grants.
 *   - `connection$`: the running connection machine, as the wallet machine hands it out;
 *   - `expectedChain`: the expected chain, the cluster's genesis hash;
 *   - `usable$`: whether the wallet can sign and send, as it changes;
 *   - `rawClient$(tenantMachine)`: the wallet in use's sign and send, its calls on the tenant machine's turns;
 *   - `client$(tenantMachine)`: a sending signer over the shared account, its sends on the tenant machine's turns,
 *     each time the connection serves with an account shared on the cluster's chain;
 *   - `stop()`: stops the wallet machine.
 */
export function solanaWallet<TGenesisHash extends string>(options: SolanaWalletOptions<TGenesisHash>, network: NetworkMachine): SolanaWallet<TGenesisHash> {
    const { expectedGenesisHash, walletSearchMs = 500, walletEvents = browserWindow() } = options;
    const timings = resolveHealthCheckTimings(options);

    const chooseWallet$ = new Subject<string>();
    const connectionProbe$ = new ReplaySubject<ConnectionProbeMachine>(1);
    const walletStarted$ = new ReplaySubject<RunningMachineSet<typeof SolanaWalletGraph.nodes, typeof SolanaWalletGraph.edges>>(1);
    const walletState$ = currentNode$(walletStarted$);
    // The running connection machine, for its own states, and as the wallet hands it out.
    const runningConnection$ = new ReplaySubject<
        RunningMachineSet<typeof SolanaWalletConnectionGraph.nodes, typeof SolanaWalletConnectionGraph.edges>
    >(1);
    const state$ = currentNode$(runningConnection$);
    // The wallet machine stopping, which ends every stream its nodes hand out.
    const walletStopped$ = walletStarted$.pipe(
        switchMap((walletMachine) => walletMachine.status$),
        filter((status) => status !== 'running')
    );

    // Every wallet that has registered itself, by URI, each one as it does, and all of them as the list grows.
    const wallets = new Map<string, StandardWallet>();
    const registered$ = new Subject<StandardWallet>();
    const infoOf = ({ name, icon }: StandardWallet): SolanaWalletInfo => ({ name, icon });
    const walletList$ = new ReplaySubject<SolanaWalletInfo[]>(1);
    walletList$.next([]);
    const subscriptions = new Subscription();
    subscriptions.add(
        (walletEvents ? registeredWallet$(walletEvents) : EMPTY).subscribe((wallet) => {
            if (wallets.has(walletUri(wallet.name))) return;
            wallets.set(walletUri(wallet.name), wallet);
            walletList$.next([...wallets.values()].map(infoOf));
            registered$.next(wallet);
        })
    );

    /**
     * The genesis hash of a Wallet Standard chain: a public cluster's from `SOLANA_NETWORKS`, and `solana:localnet`'s
     * the expected genesis hash when that is no public cluster's, as a local validator's is.
     *
     * @param chain The Wallet Standard chain, e.g. `solana:devnet`.
     * @returns The genesis hash, or `undefined` for a chain that is not Solana's.
     */
    const genesisHashOf = (chain: string): string | undefined => {
        const network = Object.entries(SOLANA_NETWORKS).find(([name]) => chain === `solana:${name}`);
        if (network !== undefined) return network[1].genesisHash;
        const onPublicCluster = Object.values(SOLANA_NETWORKS).some(({ genesisHash }) => genesisHash === expectedGenesisHash);
        return chain === 'solana:localnet' && !onPublicCluster ? expectedGenesisHash : undefined;
    };
    /**
     * The Wallet Standard chain a wallet signs and sends on for the cluster: the one it lists whose genesis hash is
     * the expected one.
     *
     * @param standard The wallet.
     * @returns The chain, or `undefined` when the wallet lists none.
     */
    const clusterChainOf = (standard: StandardWallet): string | undefined =>
        standard.chains.find((chain) => genesisHashOf(chain) === expectedGenesisHash);
    /**
     * The chain a wallet is on, as the connection's chain question asks it. The app chooses the chain, the cluster's,
     * and names it in every sign and send, so a wallet listing it is on it: the expected genesis hash. A wallet that
     * does not list it is on none of the app's, and says what it lists instead.
     *
     * @param standard The wallet.
     * @returns The expected genesis hash, or the chains the wallet lists.
     */
    const chainOf = (standard: StandardWallet): string =>
        clusterChainOf(standard) !== undefined ? expectedGenesisHash : standard.chains.join(', ');
    /**
     * The account a wallet shares on the cluster's chain, from the accounts it shares.
     *
     * @param standard The wallet.
     * @param accounts The accounts it shares.
     * @returns The account, or `undefined` when none is on the cluster's chain.
     */
    const accountOn = (standard: StandardWallet, accounts: readonly StandardWalletAccount[]): StandardWalletAccount | undefined => {
        const chain = clusterChainOf(standard);
        return chain === undefined ? undefined : accounts.find(({ chains }) => chains.includes(chain));
    };
    /**
     * Whether a chain check found the cluster's chain on a wallet that cannot sign and send a transaction
     * (`solana:signAndSendTransaction`).
     *
     * @param checked The chain check, and the wallet in use.
     * @returns `true` when the wallet serves the chain and cannot sign and send.
     */
    const cannotSignAndSend = ([on, standard]: [ChainOn, StandardWallet]): boolean =>
        isChainFound(on) && onChain(on, expectedGenesisHash) && !offers(standard, 'solana:signAndSendTransaction', 'signAndSendTransaction');

    // The wallet in use, from the wallet machine's `walletInUse`, as it registered itself.
    const walletInUse$ = walletState$.pipe(
        filter(isNode('walletInUse')),
        map(({ data }) => wallets.get(walletUri(data.wallet.name))),
        filter((standard) => standard !== undefined),
        distinctUntilChanged((last, next) => last.name === next.name),
        share({ connector: () => new ReplaySubject(1), resetOnRefCountZero: false })
    );
    const walletInUseUri$ = walletInUse$.pipe(map(({ name }) => walletUri(name)));
    // The wallet in use's changes, shared by the edges that follow them.
    const change$ = walletInUse$.pipe(switchMap(walletChange$), share());

    // Every sign and send through a wallet takes a turn from its grants, which follow the wallet in use: one raw client
    // per wallet (by URI) and tenant machine.
    const granted = grantedRawClients(
        {
            createRawClient: (uri, send$) => {
                const feature = wallets.get(uri)?.features['solana:signAndSendTransaction'];
                if (!isSignAndSendFeature(feature)) throw new Error(`The wallet ${uri} cannot sign and send a transaction.`);
                return grantedSignAndSend(feature, send$);
            },
            turnedAway,
            reachedEndpoint: walletAnswered,
        },
        walletInUseUri$,
        options.quietSecondsToLift
    );

    // The accounts each `standard:connect` of ours answered with, by wallet: a wallet need not send a change for them.
    const connected$ = new Subject<{ name: string; accounts: readonly StandardWalletAccount[] }>();
    /**
     * The account a wallet shares with the app on the cluster's chain: the accounts it already shares (a silent
     * `standard:connect`, or its `accounts` when it refuses one), then each `standard:events` change of them and each
     * of our asks it answers.
     *
     * @param standard The wallet.
     * @returns The account's address, or `undefined` while the wallet shares none on the cluster's chain, as it changes.
     */
    const account$ = (standard: StandardWallet): Observable<string | undefined> => {
        const connect = standard.features['standard:connect'];
        const alreadyShared$ = isConnectFeature(connect)
            ? defer(() => connect.connect({ silent: true })).pipe(
                  map(({ accounts }) => accounts),
                  // A wallet refusing a silent connect shares what it lists.
                  catchError(() => of(standard.accounts))
              )
            : of(standard.accounts);
        const changed$ = walletChange$(standard).pipe(
            map(({ accounts }) => accounts),
            filter((accounts) => accounts !== undefined)
        );
        const answered$ = connected$.pipe(
            filter(({ name }) => name === standard.name),
            map(({ accounts }) => accounts)
        );
        return merge(alreadyShared$, changed$, answered$).pipe(
            map((accounts) => accountOn(standard, accounts)?.address),
            distinctUntilChanged()
        );
    };

    /**
     * What `walletInUse` holds for a wallet: the wallet, every other wallet the browser offers, and the account the
     * wallet shares, each stream ending when the wallet machine stops.
     *
     * @param standard The wallet put in use.
     * @returns The node's data.
     */
    const walletInUseData = (standard: StandardWallet) => ({
        wallet: infoOf(standard),
        otherWallets$: walletList$.pipe(
            map((list) => list.filter(({ name }) => name !== standard.name)),
            takeUntil(walletStopped$)
        ),
        account$: account$(standard).pipe(
            takeUntil(walletStopped$),
            share({ connector: () => new ReplaySubject(1), resetOnRefCountZero: false })
        ),
    });

    // The search's three outcome edges share one look at what registered in time.
    const search$ = timer(walletSearchMs).pipe(
        map(() => [...wallets.values()]),
        share()
    );

    const walletMachine = SolanaWalletGraph.implement({
        foundOneWallet: {
            $: () => search$.pipe(filter((found) => found.length === 1)),
            next: ([standard]) => walletInUseData(standard),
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
            $: () => registered$,
            next: walletInUseData,
        },
        chooseWallet: {
            $: () =>
                chooseWallet$.pipe(
                    map((name) => wallets.get(walletUri(name))),
                    filter((standard) => standard !== undefined)
                ),
            next: walletInUseData,
        },
    })
        .close()
        .start('lookingForWallets');
    walletStarted$.next(walletMachine);

    // The wallet's chain, driven by each attempt to connect, each entry into `connecting`, named by the wallet's URI as
    // the connection names it: read from the chains it lists until it answers, then each change of them.
    const { chain$, changes$: chainChangesWithinAttempt$ } = walletChain({
        attempt$: state$.pipe(
            filter(isNode('connecting')),
            switchMap(() => walletInUseUri$.pipe(take(1))),
            map((uri) => ({ id: uri, uri }))
        ),
        probe$: connectionProbe$,
        ask: (uri) => {
            const standard = wallets.get(uri);
            return standard === undefined ? throwError(() => new Error(`The wallet ${uri} no longer registers itself.`)) : of(chainOf(standard));
        },
        chainChanged$: (uri) => {
            const standard = wallets.get(uri);
            return standard === undefined
                ? EMPTY
                : walletChange$(standard).pipe(
                      filter(({ chains }) => chains !== undefined),
                      map(() => chainOf(standard))
                  );
        },
        // A Solana wallet is never asked to switch: each send names its chain.
        switched$: () => EMPTY,
    });

    // On each entry into `connecting`, the probe forced and then the chain checked, of the wallet in use, by its URI.
    const { probeChecked$, chainChecked$ } = connectingChecks({
        state$,
        probe$: connectionProbe$,
        chain$,
        expectedChain: expectedGenesisHash,
        uri$: () => walletInUseUri$.pipe(take(1)),
    });
    // Every chain check but one that found the cluster's chain on a wallet that cannot sign and send, which is
    // `unsupportedWallet`.
    const checkedOnSupported$ = chainChecked$.pipe(
        withLatestFrom(walletInUse$),
        filter((checked) => !cannotSignAndSend(checked)),
        map(([on]) => on)
    );

    const implementedConnection = SolanaWalletConnectionGraph.implement({
        ...pacedTransitions({
            granted,
            state$,
        }),
        ...connectionReadyOutcomesTransitions({
            connectionProbe$,
            chain$,
            expectedChain: expectedGenesisHash,
            state$,
        }),
        ...wrongNetworkTransitions({
            chainChecked$: checkedOnSupported$,
            expectedChain: expectedGenesisHash,
        }),
        ...connectionTransitions({
            probeChecked$,
            chainChecked$: checkedOnSupported$,
            expectedChain: expectedGenesisHash,
            readFailed$: connectionProbe$.pipe(
                switchMap((probe) => merge(transportFailureCheckStarted$(probe), probeFailedWhileOverwhelmed$(probe, state$)))
            ),
            networkWentOffline$: network.state$.pipe(filter(isNode('offline'))),
            networkCameOnline$: network.state$.pipe(filter(isNode('online'))),
            state$,
            timings,
        }),
        // The wallet's chains changing. While `ready`, a change that leaves the cluster's chain is
        // `switchedToWrongNetwork` instead.
        walletChangedChain: {
            $: () =>
                chainChangesWithinAttempt$.pipe(
                    withLatestFrom(state$),
                    filter(([on, state]) => !(state.node === 'ready' && isChainFound(on) && onOtherChain(on, expectedGenesisHash))),
                    map(([on]) => on)
                ),
            next: () => ({ failedChecks: 0 }),
        },
        // The wallet lists the cluster's chain and cannot sign and send.
        walletUnsupported: {
            $: () => chainChecked$.pipe(withLatestFrom(walletInUse$), filter(cannotSignAndSend)),
            next: ([on]) => ({ uri: on.uri, reason: 'The wallet cannot sign and send a transaction.' }),
        },
        // The wallet's features changing.
        walletChangedFeatures: {
            $: () => change$.pipe(filter(({ features }) => features !== undefined)),
            next: () => ({ failedChecks: 0 }),
        },
        // The user swapped to another wallet in the wallet machine.
        walletSwapped: {
            $: () => walletInUse$.pipe(pairwise(), filter(isAnotherWallet)),
            next: () => ({ failedChecks: 0 }),
        },
    }).close();

    // The connection and its probe start together once the wallet machine first has a wallet in use: there is
    // nothing to connect through before. The probe checks the wallet in use from every sign and send through it, and
    // with none for an interval reads it for the chains it serves. The probe ends with the connection.
    const connection$ = new ReplaySubject<SolanaWalletConnection>(1);
    const startConnection = (): SolanaWalletConnection => {
        const connectionProbe = createSolanaWalletConnectionProbeMachine({
            uri$: walletInUseUri$,
            reachabilityEvidence: granted.reachabilityEvidence,
            testQuery: () =>
                walletInUseUri$.pipe(
                    take(1),
                    switchMap((uri) => {
                        const standard = wallets.get(uri);
                        return standard === undefined
                            ? throwError(() => new Error(`The wallet ${uri} no longer registers itself.`))
                            : of(standard.chains);
                    })
                ),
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
            /** Each second's count of the sign and sends through the wallet in use's grants, and the rate after it. */
            load$: granted.load$.pipe(untilStopped(running)),
        });
    };
    const connectionStart = walletInUse$.pipe(take(1)).subscribe(() => connection$.next(startConnection()));

    // Asking the wallet in use to share an account (`standard:connect`), offered while it shares none on the cluster's
    // chain. A wallet that answers with no account on the cluster's chain failed the ask, with why.
    const accountShare = createWalletAccountShareMachine({
        askToShare$: () =>
            walletInUse$.pipe(
                take(1),
                switchMap((standard) => {
                    const connect = standard.features['standard:connect'];
                    if (!isConnectFeature(connect)) return throwError(() => new Error('The wallet cannot share an account.'));
                    return defer(() => connect.connect()).pipe(
                        tap(({ accounts }) => connected$.next({ name: standard.name, accounts })),
                        map(({ accounts }) => {
                            if (accountOn(standard, accounts) === undefined)
                                throw new Error(`The wallet shared no account on ${clusterChainOf(standard) ?? expectedGenesisHash}.`);
                            return accounts;
                        })
                    );
                })
            ),
        // CHECKME: no standard says how a Solana wallet reports the user declining; code 4001, as EIP-1193's, is what
        // wallets that share both chains (Phantom, Backpack) are expected to answer, to be checked against them.
        isDeclined: ({ failed }) => requestErrorCode(failed) === USER_REJECTED_REQUEST,
        accountsChanged$: change$.pipe(filter(({ accounts }) => accounts !== undefined)),
        noAccountShared$: walletState$.pipe(
            filter(isNode('walletInUse')),
            switchMap(({ data }) => data.account$),
            map((account) => account === undefined),
            distinctUntilChanged()
        ),
        // The prompt is the wallet's own: the user can still answer it with the connection down, so nothing ends the ask.
        walletLeftReady$: NEVER,
    });

    // The account the wallet in use shares on the cluster's chain, as it changes.
    const sharedAccount$ = walletState$.pipe(
        filter(isNode('walletInUse')),
        switchMap(({ data }) => data.account$)
    );

    // The wallet signs and sends while its connection serves (`overwhelmed` still takes sends, at the rate its grants
    // allow) and it shares an account on the cluster's chain. Before its connection starts, the wallet machine's own
    // node says it cannot.
    const usable$: Observable<boolean> = combineLatest([
        merge(
            walletState$.pipe(
                takeUntil(connection$),
                map(() => false)
            ),
            state$.pipe(map((state) => SERVING_NODES.includes(state.node)))
        ),
        // With no wallet in use there is no account; with one, its account says.
        walletState$.pipe(
            switchMap((state) => (isNode('walletInUse')(state) ? state.data.account$.pipe(map((account) => account !== undefined)) : of(false)))
        ),
    ]).pipe(
        map(([serves, accountShared]) => serves && accountShared),
        distinctUntilChanged()
    );

    /**
     * The wallet in use's sign and send for the tenant machine, every call of which takes the tenant machine's turn.
     *
     * @param tenantMachine The machine the sends are for.
     * @returns The raw client, once a wallet is in use, and each wallet put in use after.
     */
    const rawClient$ = (tenantMachine: RunningMachine): Observable<SignAndSendFeature> => granted.rawClient$(tenantMachine);

    /**
     * A sending signer over the account the wallet in use shares: each transaction is signed and sent by the wallet
     * on the cluster's chain, on the tenant machine's turn.
     *
     * @param tenantMachine The machine the sends are for.
     * @returns The signer, each time the connection serves with an account shared on the cluster's chain.
     */
    const client$ = (tenantMachine: RunningMachine): Observable<TransactionSendingSigner> =>
        state$.pipe(
            filter((state) => SERVING_NODES.includes(state.node)),
            switchMap(() => combineLatest([walletInUse$.pipe(take(1)), sharedAccount$, rawClient$(tenantMachine).pipe(take(1))])),
            map(([standard, account, feature]) => {
                const chain = clusterChainOf(standard);
                const shared = standard.accounts.find((candidate) => candidate.address === account);
                return chain === undefined || shared === undefined ? undefined : { chain, shared, feature };
            }),
            filter((signing) => signing !== undefined),
            map(
                ({ chain, shared, feature }): TransactionSendingSigner => ({
                    address: address(shared.address),
                    signAndSendTransactions: (transactions) =>
                        feature
                            .signAndSendTransaction(
                                ...transactions.map((transaction) => ({
                                    account: shared,
                                    chain,
                                    transaction: new Uint8Array(getTransactionEncoder().encode(transaction)),
                                }))
                            )
                            .then((outputs) => outputs.map(({ signature }) => signatureBytes(signature))),
                })
            )
        );

    // The wallet in use stops sharing its accounts when asked: whatever it answers, the accounts it shares are none.
    const disconnect$ = new Subject<void>();
    subscriptions.add(
        disconnect$
            .pipe(
                switchMap(() => walletInUse$.pipe(take(1))),
                switchMap((standard) => {
                    const feature = standard.features['standard:disconnect'];
                    const disconnected$ = isDisconnectFeature(feature)
                        ? defer(() => feature.disconnect()).pipe(catchError(() => of(undefined)))
                        : of(undefined);
                    return disconnected$.pipe(map(() => standard.name));
                })
            )
            .subscribe((name) => connected$.next({ name, accounts: [] }))
    );

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = walletMachine;
    const wallet = Object.assign(walletMachine, {
        chooseWallet: (name: string) => chooseWallet$.next(name),
        disconnect: () => disconnect$.next(),
        accountShare,
        connection$: connection$.asObservable(),
        // The connection and the account share follow the wallet machine's states, so they stop before it does.
        stop: () => {
            connectionStart.unsubscribe();
            connection$.pipe(take(1)).subscribe((connection) => connection.stop());
            connection$.complete();
            accountShare.stop();
            stop();
            granted.stop();
            subscriptions.unsubscribe();
        },
    });

    return {
        connection$: connection$.asObservable(),
        stop: () => wallet.stop(),
        wallet,
        expectedChain: expectedGenesisHash,
        usable$,
        rawClient$,
        client$,
    } satisfies SolanaWallet<TGenesisHash>;
}

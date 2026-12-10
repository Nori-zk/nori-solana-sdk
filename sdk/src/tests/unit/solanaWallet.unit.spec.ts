import { filter, firstValueFrom, lastValueFrom, toArray } from 'rxjs';
import { SOLANA_NETWORKS } from '../../chains/solana.const.js';
import { USER_REJECTED_REQUEST } from '../../rpc/eth/eip1193.js';
import {
    solanaWallet,
    type StandardWallet,
    type StandardWalletAccount,
    type WalletChange,
} from '../../rpc/solana/transport/wallet/solanaWallet.impl.js';
import { FAST_TIMINGS, nodesUntil, startTestNetwork, statesDuring, testSubscriber, waitForNode } from '../testUtils.js';

const DEVNET = 'solana:devnet';
const MAINNET = 'solana:mainnet';
const ADDRESS_A = '11111111111111111111111111111111';
const ADDRESS_B = 'SysvarC1ock11111111111111111111111111111111';

/** A `solana:signAndSendTransaction` that the tests never call to send: it signs nothing. */
const signsNothing = async (): Promise<{ signature: Uint8Array }[]> => [];

/**
 * A wallet as an extension registers it (Wallet Standard): the chains it lists, the accounts it shares, and
 * `standard:connect`, `standard:disconnect`, `standard:events` and, unless left out, `solana:signAndSendTransaction`.
 * `onConnect` decides what the user does with a request to share an account. `change` emits a `change` event.
 */
class FakeWallet implements StandardWallet {
    readonly icon = 'data:image/svg+xml,';
    accounts: StandardWalletAccount[] = [];
    onConnect: 'accept' | 'decline' | 'never' = 'accept';
    readonly features: Record<string, unknown>;
    private listeners = new Set<(properties: WalletChange) => void>();

    constructor(
        readonly name: string,
        public chains: string[] = [DEVNET],
        signsAndSends = true
    ) {
        this.features = {
            'standard:connect': {
                connect: async ({ silent }: { silent?: boolean } = {}) => {
                    if (silent) return { accounts: this.accounts };
                    if (this.onConnect === 'never') return new Promise(() => undefined);
                    if (this.onConnect === 'decline')
                        throw Object.assign(new Error('User rejected the request.'), { code: USER_REJECTED_REQUEST });
                    this.change({ accounts: [this.accountOf(ADDRESS_A)] });
                    return { accounts: this.accounts };
                },
            },
            'standard:disconnect': { disconnect: async () => this.change({ accounts: [] }) },
            'standard:events': {
                on: (_event: 'change', listener: (properties: WalletChange) => void) => {
                    this.listeners.add(listener);
                    return () => this.listeners.delete(listener);
                },
            },
            ...(signsAndSends && { 'solana:signAndSendTransaction': { signAndSendTransaction: signsNothing } }),
        };
    }

    /** An account on the chains the wallet lists. */
    accountOf(address: string): StandardWalletAccount {
        return { address, publicKey: new Uint8Array(32), chains: this.chains, features: [] };
    }

    /** Changes what the wallet lists, and emits it, as a wallet does: after the change. */
    change(properties: WalletChange) {
        if (properties.accounts !== undefined) this.accounts = [...properties.accounts];
        if (properties.chains !== undefined) this.chains = [...properties.chains];
        setTimeout(() => [...this.listeners].forEach((listener) => listener(properties)));
    }

    registerOn(walletEvents: EventTarget) {
        walletEvents.dispatchEvent(
            new CustomEvent('wallet-standard:register-wallet', { detail: ({ register }: { register: (wallet: unknown) => void }) => register(this) })
        );
    }
}

/** Starts the Solana wallet over its own registration target and network, for a cluster's genesis hash. */
function startWallet(expectedGenesisHash: string = SOLANA_NETWORKS.devnet.genesisHash) {
    const walletEvents = new EventTarget();
    const network = startTestNetwork();
    networks.push(network);
    const { wallet, current } = solanaWallet(
        { ...FAST_TIMINGS, expectedGenesisHash, walletSearchMs: 30, walletEvents },
        network.network
    );
    return { wallet, current, walletEvents, network };
}

/** Every network a test started, stopped after it. */
const networks: ReturnType<typeof startTestNetwork>[] = [];
afterEach(() => networks.splice(0).forEach((network) => network.stop()));

/** The wallet's connection, once a wallet is in use. */
const walletConnection = (wallet: ReturnType<typeof startWallet>['wallet']) => firstValueFrom(wallet.connection$);

/** The account the wallet in use shares, as it is now. */
const walletInUseAccount$ = async (wallet: ReturnType<typeof startWallet>['wallet']) =>
    (await waitForNode(wallet, 'walletInUse')).data.account$;

describe('Solana wallet machine', () => {
    test('with no wallet it says so, and puts one in use when it is registered later', async () => {
        const { wallet, walletEvents } = startWallet();
        await waitForNode(wallet, 'noWalletFound');

        const phantom = new FakeWallet('Phantom');
        phantom.registerOn(walletEvents);
        const inUse = await waitForNode(wallet, 'walletInUse');
        expect(inUse.data.wallet).toEqual({ name: 'Phantom', icon: phantom.icon });
        const ready = await waitForNode(await walletConnection(wallet), 'ready');
        expect(ready.data).toEqual(expect.objectContaining({ url: 'Phantom' }));
        wallet.stop();
    });

    test('with several wallets it waits for the app to choose one', async () => {
        const { wallet, walletEvents } = startWallet();
        new FakeWallet('Phantom').registerOn(walletEvents);
        new FakeWallet('Solflare').registerOn(walletEvents);

        const choosing = await waitForNode(wallet, 'choosingWallet');
        expect((await firstValueFrom(choosing.data.wallets$)).map(({ name }) => name)).toEqual(['Phantom', 'Solflare']);
        wallet.chooseWallet('Solflare');
        const inUse = await waitForNode(wallet, 'walletInUse');
        expect(inUse.data.wallet.name).toBe('Solflare');
        expect((await firstValueFrom(inUse.data.otherWallets$)).map(({ name }) => name)).toEqual(['Phantom']);
        wallet.stop();
    });

    test("a wallet that does not list the cluster's chain is on another chain, and connects again when it lists it", async () => {
        const { wallet, walletEvents } = startWallet();
        const phantom = new FakeWallet('Phantom', [MAINNET]);
        phantom.registerOn(walletEvents);
        const connection = await walletConnection(wallet);

        const wrong = await waitForNode(connection, 'wrongNetwork');
        expect(wrong.data).toEqual(
            expect.objectContaining({
                url: 'Phantom',
                found: MAINNET,
                expected: SOLANA_NETWORKS.devnet.genesisHash,
            })
        );
        phantom.change({ chains: [MAINNET, DEVNET] });
        await waitForNode(connection, 'ready');
        wallet.stop();
    });

    test('a wallet that cannot sign and send says so, and connects again when its features change', async () => {
        const { wallet, walletEvents } = startWallet();
        const phantom = new FakeWallet('Phantom', [DEVNET], false);
        phantom.registerOn(walletEvents);
        const connection = await walletConnection(wallet);

        const unsupported = await waitForNode(connection, 'unsupportedWallet');
        expect(unsupported.data).toEqual({ url: 'Phantom', reason: 'The wallet cannot sign and send a transaction.' });
        phantom.features['solana:signAndSendTransaction'] = { signAndSendTransaction: signsNothing };
        phantom.change({ features: phantom.features });
        await waitForNode(connection, 'ready');
        wallet.stop();
    });

    test("on a local validator, the wallet's localnet is the cluster's chain", async () => {
        const { wallet, walletEvents } = startWallet('LocalGenesisHash1111111111111111111111111111');
        new FakeWallet('Phantom', ['solana:localnet']).registerOn(walletEvents);
        await waitForNode(await walletConnection(wallet), 'ready');
        wallet.stop();
    });

    test('the account the wallet in use shares follows the wallet', async () => {
        const { wallet, walletEvents } = startWallet();
        const phantom = new FakeWallet('Phantom');
        phantom.accounts = [phantom.accountOf(ADDRESS_A)];
        phantom.registerOn(walletEvents);
        const account$ = await walletInUseAccount$(wallet);

        expect(await firstValueFrom(account$)).toBe(ADDRESS_A);
        phantom.change({ accounts: [phantom.accountOf(ADDRESS_B)] });
        expect(await firstValueFrom(account$.pipe(filter((account) => account === ADDRESS_B)))).toBe(ADDRESS_B);
        wallet.disconnect();
        expect(await firstValueFrom(account$.pipe(filter((account) => account === undefined)))).toBeUndefined();
        wallet.stop();
    });

    test('while it serves and shares an account, it gives a signer over that account', async () => {
        const { wallet, current, walletEvents } = startWallet();
        const phantom = new FakeWallet('Phantom');
        phantom.accounts = [phantom.accountOf(ADDRESS_A)];
        phantom.registerOn(walletEvents);
        await waitForNode(await walletConnection(wallet), 'ready');
        await firstValueFrom((await walletInUseAccount$(wallet)).pipe(filter((account) => account === ADDRESS_A)));

        expect(current(testSubscriber())?.address).toBe(ADDRESS_A);
        wallet.stop();
    });

    test('swapping to another wallet connects again, through the wallet now in use', async () => {
        const { wallet, walletEvents } = startWallet();
        new FakeWallet('Phantom').registerOn(walletEvents);
        new FakeWallet('Solflare').registerOn(walletEvents);
        await waitForNode(wallet, 'choosingWallet');
        wallet.chooseWallet('Phantom');
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'ready');

        const moves = nodesUntil(connection, 'ready');
        wallet.chooseWallet('Solflare');
        expect(await moves).toEqual(['connecting', 'ready']);
        expect((await waitForNode(connection, 'ready')).data).toEqual(expect.objectContaining({ url: 'Solflare' }));
        wallet.stop();
    });

    test('stopping the wallet stops its connection and its account share, and ends what it handed out', async () => {
        const { wallet, walletEvents } = startWallet();
        new FakeWallet('Phantom').registerOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'ready');
        const account$ = await walletInUseAccount$(wallet);
        const connections = lastValueFrom(wallet.connection$.pipe(toArray()));

        wallet.stop();
        expect(await firstValueFrom(connection.status$.pipe(filter((status) => status !== 'running')))).toBe('stopped');
        expect(await firstValueFrom(connection.connectionProbe.status$.pipe(filter((status) => status !== 'running')))).toBe('stopped');
        expect(await firstValueFrom(wallet.accountShare.status$.pipe(filter((status) => status !== 'running')))).toBe('stopped');
        expect(await connections).toEqual([connection]);
        await lastValueFrom(account$.pipe(toArray()));
    });
});

describe('Solana wallet account share', () => {
    /** A wallet on the cluster's chain sharing no account, in use and served by its connection. */
    async function walletServing(onConnect: FakeWallet['onConnect']) {
        const started = startWallet();
        const phantom = new FakeWallet('Phantom');
        phantom.onConnect = onConnect;
        phantom.registerOn(started.walletEvents);
        await waitForNode(await walletConnection(started.wallet), 'ready');
        const account$ = await walletInUseAccount$(started.wallet);
        expect(await firstValueFrom(account$)).toBeUndefined();
        return { ...started, phantom, account$ };
    }

    test('shares no account, then one when the user accepts: the ask ends and the account follows', async () => {
        const { wallet, account$ } = await walletServing('accept');

        const asked = nodesUntil(wallet.accountShare, 'notAsking');
        wallet.accountShare.shareAccount();
        expect(await asked).toEqual(['askingToShareAccount', 'notAsking']);
        expect(await firstValueFrom(account$.pipe(filter((account) => account === ADDRESS_A)))).toBe(ADDRESS_A);
        wallet.stop();
    });

    test('the connection going down leaves the ask open: the user can still answer the prompt in the wallet', async () => {
        const { wallet, network } = await walletServing('never');

        const asking = nodesUntil(wallet.accountShare, 'askingToShareAccount');
        wallet.accountShare.shareAccount();
        await asking;
        const during = statesDuring(wallet.accountShare, 300);
        network.goOffline();
        await waitForNode(await walletConnection(wallet), 'offline');

        expect(new Set((await during).map(({ node }) => node))).toEqual(new Set(['askingToShareAccount']));
        wallet.stop();
    });

    test('a decline waits for a fresh ask, and connecting from inside the wallet ends it', async () => {
        const { wallet, phantom, account$ } = await walletServing('decline');

        const declined = nodesUntil(wallet.accountShare, 'shareDeclined');
        wallet.accountShare.shareAccount();
        expect(await declined).toEqual(['askingToShareAccount', 'shareDeclined']);

        const askEnded = nodesUntil(wallet.accountShare, 'notAsking');
        phantom.change({ accounts: [phantom.accountOf(ADDRESS_B)] });
        expect(await askEnded).toEqual(['notAsking']);
        expect(await firstValueFrom(account$.pipe(filter((account) => account === ADDRESS_B)))).toBe(ADDRESS_B);
        wallet.stop();
    });
});

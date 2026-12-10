import { startProbeMachine } from '../../rpc/connection/probe/connectionProbe.impl.js';
import { toQuantity } from 'ethers';
import { BehaviorSubject, filter, firstValueFrom, lastValueFrom, NEVER, of, toArray } from 'rxjs';
import {
    type Eip1193EventProvider,
    LIMIT_EXCEEDED,
    USER_REJECTED_REQUEST,
} from '../../rpc/eth/eip1193.js';
import { ethereumWallet } from '../../rpc/eth/transport/wallet/ethereumWallet.impl.js';
import type { WalletInfo } from '../../rpc/eth/transport/wallet/ethereumWallet.js';
import { type NetworkMachine } from '../../rpc/connection/network.impl.js';
import { checkPassedNow } from '../../rpc/connection/probe/check.js';
import {
    EXPECTED_CHAIN_ID,
    FAST_TIMINGS,
    nodesUntil,
    statesDuring,
    TARGET_A,
    TARGET_B,
    waitForNode,
    waitForState,
} from '../testUtils.js';

const OTHER_CHAIN_ID = 1n;

/**
 * A wallet as an extension provides it: answers `eth_chainId`, `eth_blockNumber` and `eth_accounts`, takes switch
 * requests and requests to share an account, and emits `chainChanged`, `accountsChanged`, `connect` and
 * `disconnect`. `onSwitchRequest` and `onShareRequest` decide what the user does with each request. While it does not
 * answer, its requests never settle; while it turns requests away, it rejects them for too many requests.
 */
class FakeWallet implements Eip1193EventProvider {
    chainId = OTHER_CHAIN_ID;
    blockNumber = 1;
    accounts: string[] = [];
    answers = true;
    turningAway = false;
    switchRequests = 0;
    onSwitchRequest: 'accept' | 'decline' | 'fail' | 'ignore' = 'accept';
    onShareRequest: 'accept' | 'decline' | 'alreadyPending' | 'never' = 'accept';
    private listeners = new Map<string, Set<(...args: unknown[]) => void>>();

    constructor(readonly info: WalletInfo) {}

    async request({
        method,
    }: {
        method: string;
        params?: unknown[] | Record<string, unknown>;
    }) {
        if (method === 'eth_chainId' || method === 'eth_blockNumber' || method === 'eth_accounts') {
            if (!this.answers) return new Promise(() => undefined);
            if (this.turningAway) throw Object.assign(new Error('Limit exceeded.'), { code: LIMIT_EXCEEDED });
            if (method === 'eth_accounts') return this.accounts;
            return toQuantity(
                method === 'eth_chainId' ? this.chainId : this.blockNumber
            );
        }
        if (method === 'wallet_switchEthereumChain') {
            this.switchRequests++;
            if (this.onSwitchRequest === 'ignore') return new Promise(() => undefined);
            if (this.onSwitchRequest === 'decline') {
                throw Object.assign(new Error('User rejected the request.'), {
                    code: USER_REJECTED_REQUEST,
                });
            }
            if (this.onSwitchRequest === 'fail') {
                throw Object.assign(new Error('Unrecognized chain ID.'), {
                    code: 4902,
                });
            }
            this.changeChain(EXPECTED_CHAIN_ID);
            return null;
        }
        if (method === 'eth_requestAccounts') {
            if (this.onShareRequest === 'never') return new Promise(() => undefined);
            if (this.onShareRequest === 'decline')
                throw Object.assign(new Error('User rejected the request.'), { code: USER_REJECTED_REQUEST });
            if (this.onShareRequest === 'alreadyPending')
                throw Object.assign(new Error('A request is already pending.'), { code: -32002 });
            this.changeAccounts([TARGET_A]);
            return this.accounts;
        }
        throw new Error(`Unexpected request ${method}`);
    }

    on(event: string, listener: (...args: unknown[]) => void) {
        if (!this.listeners.has(event)) this.listeners.set(event, new Set());
        this.listeners.get(event)?.add(listener);
    }

    removeListener(event: string, listener: (...args: unknown[]) => void) {
        this.listeners.get(event)?.delete(listener);
    }

    // Emits to a copy of the listeners, as an EventEmitter does: a listener
    // added while the event is being delivered does not receive it.
    emit(event: string, ...args: unknown[]) {
        setTimeout(() =>
            [...(this.listeners.get(event) ?? [])].forEach((listener) =>
                listener(...args)
            )
        );
    }

    changeChain(chainId: bigint) {
        this.chainId = chainId;
        this.emit('chainChanged', toQuantity(chainId));
    }

    changeAccounts(accounts: string[]) {
        this.accounts = accounts;
        this.emit('accountsChanged', accounts);
    }

    announceOn(walletEvents: EventTarget) {
        walletEvents.dispatchEvent(
            new CustomEvent('eip6963:announceProvider', {
                detail: { info: this.info, provider: this },
            })
        );
    }
}

const walletInfo = (name: string): WalletInfo => ({
    uuid: `${name}-uuid`,
    name,
    icon: 'data:image/svg+xml,',
    rdns: `io.${name.toLowerCase()}`,
});

/**
 * Starts the wallet over its own announcement target and network, with a switch request's timeout. The network's
 * probe always passes a forced check, and Ethereum has no clock.
 */
function startWallet(switchTimeoutMs?: number) {
    const walletEvents = new EventTarget();
    const network$ = new BehaviorSubject<{ node: 'online' | 'offline' }>({
        node: 'online',
    });
    const { wallet } = ethereumWallet(
        {
            ...FAST_TIMINGS,
            expectedChainId: EXPECTED_CHAIN_ID,
            walletSearchMs: 30,
            switchTimeoutMs,
            walletEvents,
            injectedProvider: undefined,
        },
        { state$: network$ } as unknown as NetworkMachine,
        startProbeMachine({ scheduled$: () => NEVER, forced: () => ({ transportFailure: undefined, check$: () => of(checkPassedNow()) }) }),
        NEVER
    );
    return { wallet, walletEvents, network$ };
}

/** The wallet's connection, once a wallet is in use. */
const walletConnection = (wallet: ReturnType<typeof startWallet>['wallet']) => firstValueFrom(wallet.connection$);

/** The account the wallet in use shares, as it is now. */
const walletInUseAccount$ = async (wallet: ReturnType<typeof startWallet>['wallet']) => {
    const inUse = await waitForNode(wallet, 'walletInUse');
    return inUse.data.account$;
};

describe('Ethereum wallet machine', () => {
    test('with no wallet it says so, and puts one in use when it is installed later', async () => {
        const { wallet, walletEvents } = startWallet();
        await waitForNode(wallet, 'noWalletFound');

        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        metamask.announceOn(walletEvents);
        const inUse = await waitForNode(wallet, 'walletInUse');
        expect(inUse.data.wallet).toEqual(metamask.info);
        const ready = await waitForNode(await walletConnection(wallet), 'ready');
        expect(ready.data).toEqual(expect.objectContaining({ url: metamask.info.uuid }));
        wallet.stop();
    });

    test('with several wallets it waits for the app to choose one', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        const rabby = new FakeWallet(walletInfo('Rabby'));
        rabby.chainId = EXPECTED_CHAIN_ID;
        metamask.announceOn(walletEvents);
        rabby.announceOn(walletEvents);

        const choosing = await waitForNode(wallet, 'choosingWallet');
        expect(await firstValueFrom(choosing.data.wallets$)).toEqual([metamask.info, rabby.info]);

        wallet.chooseWallet('not-a-wallet');
        const stillChoosing = (await statesDuring(wallet, 20)).map(({ node }) => node);
        expect(new Set(stillChoosing)).toEqual(new Set(['choosingWallet']));
        wallet.chooseWallet(rabby.info.uuid);
        const inUse = await waitForNode(wallet, 'walletInUse');
        expect(inUse.data.wallet).toEqual(rabby.info);
        expect(await firstValueFrom(inUse.data.otherWallets$)).toEqual([metamask.info]);
        const ready = await waitForNode(await walletConnection(wallet), 'ready');
        expect(ready.data).toEqual(expect.objectContaining({ url: rabby.info.uuid }));
        wallet.stop();
    });

    test('a wallet announced while one is in use joins the other wallets', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.announceOn(walletEvents);
        const inUse = await waitForNode(wallet, 'walletInUse');
        expect(await firstValueFrom(inUse.data.otherWallets$)).toEqual([]);

        const rabby = new FakeWallet(walletInfo('Rabby'));
        rabby.announceOn(walletEvents);
        expect(await firstValueFrom(inUse.data.otherWallets$.pipe(filter((others) => others.length > 0)))).toEqual([rabby.info]);
        wallet.stop();
    });

    test('swapping to another wallet connects again, through the wallet now in use', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        const rabby = new FakeWallet(walletInfo('Rabby'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        rabby.chainId = EXPECTED_CHAIN_ID;
        metamask.announceOn(walletEvents);
        rabby.announceOn(walletEvents);
        await waitForNode(wallet, 'choosingWallet');
        wallet.chooseWallet(metamask.info.uuid);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'ready');

        const moves = nodesUntil(connection, 'ready');
        wallet.chooseWallet(rabby.info.uuid);
        expect(await moves).toEqual(['connecting', 'ready']);
        expect((await waitForNode(wallet, 'walletInUse')).data.wallet).toEqual(rabby.info);
        expect((await waitForNode(connection, 'ready')).data).toEqual(expect.objectContaining({ url: rabby.info.uuid }));
        wallet.stop();
    });

    test('the account the wallet in use shares follows the wallet', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        metamask.accounts = [TARGET_A];
        metamask.announceOn(walletEvents);
        const account$ = await walletInUseAccount$(wallet);

        expect(await firstValueFrom(account$)).toBe(TARGET_A);
        metamask.changeAccounts([TARGET_B]);
        expect(await firstValueFrom(account$.pipe(filter((account) => account === TARGET_B)))).toBe(TARGET_B);
        metamask.changeAccounts([]);
        expect(await firstValueFrom(account$.pipe(filter((account) => account === undefined)))).toBeUndefined();
        wallet.stop();
    });

    test('stopping the wallet stops its connection and its account share, and ends what it handed out', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        metamask.announceOn(walletEvents);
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

    test('on another chain the app can ask to switch, and an accepted switch is followed', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);

        const wrong = await waitForNode(connection, 'wrongNetwork');
        expect(wrong.data).toEqual(
            expect.objectContaining({
                url: metamask.info.uuid,
                found: OTHER_CHAIN_ID.toString(),
                expected: EXPECTED_CHAIN_ID.toString(),
                lastSwitchError: '',
            })
        );
        connection.switchToExpectedChain();
        await waitForNode(connection, 'ready');
        expect(metamask.switchRequests).toBe(1);
        wallet.stop();
    });

    test('a declined switch is not asked again until the user changes chain', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.onSwitchRequest = 'decline';
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'wrongNetwork');

        connection.switchToExpectedChain();
        await waitForNode(connection, 'switchDeclined');
        connection.switchToExpectedChain();
        connection.switchToExpectedChain();
        const stillDeclined = (await statesDuring(connection, 50)).map(({ node }) => node);
        expect(new Set(stillDeclined)).toEqual(new Set(['switchDeclined']));
        expect(metamask.switchRequests).toBe(1);

        metamask.changeChain(EXPECTED_CHAIN_ID);
        await waitForNode(connection, 'ready');
        wallet.stop();
    });

    test('a switch the wallet fails returns to the other chain with its error, and may be asked again', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.onSwitchRequest = 'fail';
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'wrongNetwork');

        const moves = nodesUntil(connection, 'wrongNetwork');
        connection.switchToExpectedChain();
        expect(await moves).toEqual(['askingToSwitchChain', 'wrongNetwork']);
        const latest = await waitForNode(connection, 'wrongNetwork');
        expect(latest.data).toEqual(
            expect.objectContaining({
                lastSwitchError: 'Unrecognized chain ID.',
            })
        );

        metamask.onSwitchRequest = 'accept';
        connection.switchToExpectedChain();
        await waitForNode(connection, 'ready');
        expect(metamask.switchRequests).toBe(2);
        wallet.stop();
    });

    test('a switch request that succeeds is the wallet changing chain, even when the wallet sends no chainChanged', async () => {
        const { wallet, walletEvents } = startWallet(60_000);
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        // A Node provider: it switches, and never emits chainChanged.
        metamask.emit = () => undefined;
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'wrongNetwork');

        connection.switchToExpectedChain();
        await waitForNode(connection, 'ready', 5_000);
        wallet.stop();
    });

    test('a wallet that does not answer is asked again with backoff', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        metamask.answers = false;
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);

        const waitingToRetry = await waitForNode(connection, 'waitingToRetry');
        expect(waitingToRetry.data).toEqual(
            expect.objectContaining({ failedChecks: 1 })
        );
        await waitForNode(connection, 'waitingToRetry');
        metamask.answers = true;
        await waitForNode(connection, 'ready');
        wallet.stop();
    });

    test('a chain change while ready is followed to the other chain', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'ready');

        metamask.changeChain(OTHER_CHAIN_ID);
        await waitForNode(connection, 'wrongNetwork');
        wallet.stop();
    });

    test('while ready its probe checks the wallet, and every check that passes keeps it ready', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'ready');

        const probeStates = statesDuring(connection.connectionProbe, 400);
        const states = (await statesDuring(connection, 400)).map(({ node }) => node);
        expect(new Set(states)).toEqual(new Set(['ready']));
        // The probe's own checks ran: it went through `checking` and came out `connected`.
        const probeNodes = (await probeStates).map(({ node }) => node);
        expect(probeNodes).toContain('checking');
        expect(probeNodes).not.toContain('disconnected');
        wallet.stop();
    });

    test('a wallet that stops answering while ready is found by its probe, and a disconnect and reconnect recover', async () => {
        const { wallet, walletEvents } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'ready');

        // The probe's test query goes unanswered for its timeout, and the check fails.
        metamask.answers = false;
        await waitForNode(connection, 'waitingToRetry');

        metamask.answers = true;
        metamask.emit('connect', { chainId: toQuantity(EXPECTED_CHAIN_ID) });
        await waitForNode(connection, 'ready');

        metamask.emit('disconnect');
        await waitForNode(connection, 'waitingToRetry');
        wallet.stop();
    });

    test('going offline pauses it, and coming back online checks again', async () => {
        const { wallet, walletEvents, network$ } = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'ready');

        network$.next({ node: 'offline' });
        const offline = await waitForNode(connection, 'offline');
        expect(offline.data).toEqual({});
        network$.next({ node: 'online' });
        await waitForNode(connection, 'ready');
        wallet.stop();
    });

    test('a switch request left unanswered returns to the other chain after its timeout, and may be asked again', async () => {
        const { wallet, walletEvents } = startWallet(50);
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.onSwitchRequest = 'ignore';
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'wrongNetwork');

        const moves = nodesUntil(connection, 'wrongNetwork');
        connection.switchToExpectedChain();
        expect(await moves).toEqual(['askingToSwitchChain', 'wrongNetwork']);
        const latest = await waitForNode(connection, 'wrongNetwork');
        expect(latest.data).toEqual(expect.objectContaining({ lastSwitchError: expect.stringContaining('within 50 ms') }));

        metamask.onSwitchRequest = 'accept';
        connection.switchToExpectedChain();
        await waitForNode(connection, 'ready');
        wallet.stop();
    });

    test('a disconnect on the other chain, while asking to switch or after a declined switch, moves to waitingToRetry', async () => {
        const { wallet, walletEvents } = startWallet(60_000);
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'wrongNetwork');
        metamask.emit('disconnect');
        await waitForNode(connection, 'waitingToRetry');

        metamask.emit('connect', { chainId: toQuantity(OTHER_CHAIN_ID) });
        await waitForNode(connection, 'wrongNetwork');
        metamask.onSwitchRequest = 'ignore';
        connection.switchToExpectedChain();
        await waitForNode(connection, 'askingToSwitchChain');
        metamask.emit('disconnect');
        await waitForNode(connection, 'waitingToRetry');

        metamask.emit('connect', { chainId: toQuantity(OTHER_CHAIN_ID) });
        await waitForNode(connection, 'wrongNetwork');
        metamask.onSwitchRequest = 'decline';
        connection.switchToExpectedChain();
        await waitForNode(connection, 'switchDeclined');
        metamask.emit('disconnect');
        await waitForNode(connection, 'waitingToRetry');
        wallet.stop();
    });

    test('going offline while asking to switch or after a declined switch pauses it', async () => {
        const { wallet, walletEvents, network$ } = startWallet(60_000);
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.onSwitchRequest = 'ignore';
        metamask.announceOn(walletEvents);
        const connection = await walletConnection(wallet);
        await waitForNode(connection, 'wrongNetwork');
        connection.switchToExpectedChain();
        await waitForNode(connection, 'askingToSwitchChain');
        network$.next({ node: 'offline' });
        await waitForNode(connection, 'offline');

        metamask.onSwitchRequest = 'decline';
        network$.next({ node: 'online' });
        await waitForNode(connection, 'wrongNetwork');
        connection.switchToExpectedChain();
        await waitForNode(connection, 'switchDeclined');
        network$.next({ node: 'offline' });
        await waitForNode(connection, 'offline');
        wallet.stop();
    });
});

describe('Ethereum wallet account share', () => {
    /** A wallet on the expected chain sharing no account, in use and served by its connection. */
    async function walletServing(onShareRequest: FakeWallet['onShareRequest']) {
        const started = startWallet();
        const metamask = new FakeWallet(walletInfo('MetaMask'));
        metamask.chainId = EXPECTED_CHAIN_ID;
        metamask.onShareRequest = onShareRequest;
        metamask.announceOn(started.walletEvents);
        const connection = await walletConnection(started.wallet);
        await waitForNode(connection, 'ready');
        const account$ = await walletInUseAccount$(started.wallet);
        expect(await firstValueFrom(account$)).toBeUndefined();
        return { ...started, metamask, connection, account$ };
    }

    test('shares no account, then one when the user accepts: the ask ends and the account follows', async () => {
        const { wallet, account$ } = await walletServing('accept');

        const asked = nodesUntil(wallet.accountShare, 'notAsking');
        wallet.accountShare.shareAccount();
        expect(await asked).toEqual(['askingToShareAccount', 'notAsking']);
        expect(await firstValueFrom(account$.pipe(filter((account) => account === TARGET_A)))).toBe(TARGET_A);
        wallet.stop();
    });

    test('the account follows an accepted ask even from a wallet that sends no accountsChanged', async () => {
        const { wallet, metamask, account$ } = await walletServing('accept');
        metamask.emit = () => undefined;

        wallet.accountShare.shareAccount();
        expect(await firstValueFrom(account$.pipe(filter((account) => account === TARGET_A)))).toBe(TARGET_A);
        wallet.stop();
    });

    test('a decline waits for a fresh ask, and connecting from inside the wallet ends it', async () => {
        const { wallet, metamask, account$ } = await walletServing('decline');

        const declined = nodesUntil(wallet.accountShare, 'shareDeclined');
        wallet.accountShare.shareAccount();
        expect(await declined).toEqual(['askingToShareAccount', 'shareDeclined']);

        const askEnded = nodesUntil(wallet.accountShare, 'notAsking');
        metamask.changeAccounts([TARGET_B]);
        expect(await askEnded).toEqual(['notAsking']);
        expect(await firstValueFrom(account$.pipe(filter((account) => account === TARGET_B)))).toBe(TARGET_B);
        wallet.stop();
    });

    test('any other failure ends the ask with the error kept for logs, and shares no account', async () => {
        const { wallet, account$ } = await walletServing('alreadyPending');

        const asked = nodesUntil(wallet.accountShare, 'notAsking');
        wallet.accountShare.shareAccount();
        expect(await asked).toEqual(['askingToShareAccount', 'notAsking']);
        expect((await waitForNode(wallet.accountShare, 'notAsking')).data.lastShareError).toContain('already pending');
        expect(await firstValueFrom(account$)).toBeUndefined();
        wallet.stop();
    });

    test('the connection overwhelmed still serves: asking stays asking', async () => {
        const { wallet, metamask, connection } = await walletServing('never');

        const asking = nodesUntil(wallet.accountShare, 'askingToShareAccount');
        wallet.accountShare.shareAccount();
        await asking;
        const during = statesDuring(wallet.accountShare, 300);
        metamask.turningAway = true;
        await waitForNode(connection, 'overwhelmed');

        expect(new Set((await during).map(({ node }) => node))).toEqual(new Set(['askingToShareAccount']));
        wallet.stop();
    });

    test('the connection leaving while asking ends the ask', async () => {
        const { wallet, network$ } = await walletServing('never');

        const asking = nodesUntil(wallet.accountShare, 'askingToShareAccount');
        wallet.accountShare.shareAccount();
        await asking;
        network$.next({ node: 'offline' });
        await waitForState(wallet.accountShare, (state) => state.node === 'notAsking');
        wallet.stop();
    });
});

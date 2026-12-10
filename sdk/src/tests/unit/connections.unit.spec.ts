import { type RunningNode } from '@yaw-rx/ystate/selectors';
import { type Address } from '@solana/kit';
import { BehaviorSubject, defer, firstValueFrom, NEVER, Observable, of, Subject, throwError } from 'rxjs';
import { TransportsNotProvidedError } from '../../rpc/connection/apiMethodTransportSupport.js';
import { type ChainChangesState } from '../../rpc/connection/chain/chainChanges.js';
import { type ChainChanges, createChainChangesMachine } from '../../rpc/connection/chain/chainChanges.impl.js';
import { ConnectionNotReadyError } from '../../rpc/connection/connectionNotReady.js';
import {
    ethereumChain,
    type EthereumTransports,
    forCalls$,
    forLogs$,
    forSolana$,
    solanaChain,
    type SolanaTransports,
} from '../../rpc/connection/connections.js';
import { type JsonRpcSubscription } from '../../rpc/connection/transport/websocket/jsonRpc.js';
import {
    type SeatedSubscriptionEvent,
    SubscriptionRefusedError,
} from '../../rpc/connection/transport/websocket/seatPool.js';
import { MAX_BLOCK_RANGE_PER_QUERY } from '../../rpc/eth/blockRanges.js';
import { EthRpcTransportError } from '../../rpc/eth/errors.js';
import { SolanaRpcTransportError } from '../../rpc/solana/errors.js';
import { createSolanaChangesMachine } from '../../rpc/solana/solanaChanges.impl.js';
import { type SolanaRpc } from '../../rpc/solana/transport/http.js';
import { expectMachineStopped, QUEUE_ADDRESS, statesDuring, testSubscriber, waitForState } from '../testUtils.js';

/**
 * A transport whose machine's node the test sets, standing in for a real
 * one. Serving, it is on the URL its name gives, and its provider for that
 * URL names it.
 */
function fakeTransport(name: string, node: string) {
    const url = `https://${name}.test`;
    const state$ = new BehaviorSubject<RunningNode>({ node, data: { url } });
    return {
        name,
        url,
        state$,
        /** Moves its machine to `node`, on its URL. */
        moveTo: (next: string) => state$.next({ node: next, data: { url } }),
        transport: {
            connection: { state$ },
            // As the Ethereum wallet: its wallet machine, with a wallet in use whose connection is this machine.
            wallet: { state$: of({ node: 'walletInUse', data: {} }), connection$: of({ state$ }) },
            providerOf: () => ({ name }),
            current: () => ({ name }),
            load$: NEVER,
            close: (): void => undefined,
        },
    };
}

/**
 * A websocket transport whose pool the test drives: each subscription asked
 * of it sees the events the test sends on `events$` (whether it has a seat,
 * the node accepting it, its pushes), and `asked` holds what it was asked to
 * subscribe to, with the seat priority.
 */
function fakeWebsocket(node: string) {
    const fake = fakeTransport('websocket', node);
    const events$ = new Subject<SeatedSubscriptionEvent<unknown>>();
    const asked: { subscription: JsonRpcSubscription; priority: string }[] = [];
    const subscription$ = (subscription: JsonRpcSubscription, priority: string) =>
        new Observable<SeatedSubscriptionEvent<unknown>>((subscriber) => {
            asked.push({ subscription, priority });
            return events$.subscribe(subscriber);
        });
    return {
        ...fake,
        events$,
        asked,
        /** The pool gives the subscription a seat, and the node accepts it. */
        seatAndAccept: () => {
            events$.next({ kind: 'hasSeat' });
            events$.next({ kind: 'acknowledged' });
        },
        push: () => events$.next({ kind: 'received', event: {} }),
        transport: {
            ...fake.transport,
            socket: { url$: of(fake.url), complete: (): void => undefined },
            clientOf: () => ({ request$: () => NEVER, subscription$ }),
            metrics$: NEVER,
            warnings$: NEVER,
        },
    };
}

const chainOf = (transports: Record<string, unknown>, order: Parameters<typeof ethereumChain>[1]) =>
    ethereumChain(transports as unknown as EthereumTransports, order, 20);

/** The fake transport's name, from its provider. */
const nameOf = (provider: unknown) => (provider as { name: string }).name;

/** The machine's first state matching `matches`, failing after a second. */
const stateWhere = (machine: ChainChanges, matches: (state: ChainChangesState) => boolean) =>
    waitForState(machine, matches, 1_000);

/** The changes a state has counted. */
const changesOf = (state: ChainChangesState) => ('changes' in state.data ? state.data.changes : 0);

describe('forCalls$ and forLogs$', () => {
    const subscriber = testSubscriber();

    test('run on the first ready transport in the configurer\'s order', async () => {
        const http = fakeTransport('http', 'ready');
        const wallet = fakeTransport('wallet', 'ready');
        const ethereum = chainOf(
            { http: http.transport, wallet: wallet.transport },
            { calls: ['wallet', 'http'], logs: ['http', 'wallet'] }
        );
        const used = (provider: unknown) => of(nameOf(provider));
        expect(await firstValueFrom(forCalls$(ethereum, subscriber, used))).toBe('wallet');
        expect(await firstValueFrom(forLogs$(ethereum, subscriber, used))).toBe('http');
    });

    test('an API method\'s transport support is applied to the configurer\'s order', async () => {
        const http = fakeTransport('http', 'ready');
        const wallet = fakeTransport('wallet', 'ready');
        const ethereum = chainOf(
            { http: http.transport, wallet: wallet.transport },
            { calls: ['wallet', 'http'], logs: ['http', 'wallet'] }
        );
        const used = (provider: unknown) => of(nameOf(provider));
        expect(await firstValueFrom(forCalls$(ethereum, subscriber, used, { only: ['http'] }))).toBe('http');
        expect(await firstValueFrom(forLogs$(ethereum, subscriber, used, { prefer: ['wallet'] }))).toBe('wallet');
    });

    test('run on a transport that is overwhelmed: it still serves, at the rate its grants allow', async () => {
        const http = fakeTransport('http', 'overwhelmed');
        const ethereum = chainOf({ http: http.transport }, { calls: ['http'] });
        expect(await firstValueFrom(forCalls$(ethereum, subscriber, (provider) => of(nameOf(provider))))).toBe('http');
    });

    test('skip a transport that is not ready', async () => {
        const http = fakeTransport('http', 'waitingToRetry');
        const wallet = fakeTransport('wallet', 'ready');
        const ethereum = chainOf(
            { http: http.transport, wallet: wallet.transport },
            { calls: ['http', 'wallet'], logs: ['http'] }
        );
        expect(await firstValueFrom(forCalls$(ethereum, subscriber, (provider) => of(nameOf(provider))))).toBe('wallet');
    });

    test('a request that never reached the node runs again on the next transport', async () => {
        const http = fakeTransport('http', 'ready');
        const wallet = fakeTransport('wallet', 'ready');
        const ethereum = chainOf(
            { http: http.transport, wallet: wallet.transport },
            { calls: ['http', 'wallet'], logs: ['http'] }
        );
        const runs: string[] = [];
        const result = await firstValueFrom(
            forCalls$(ethereum, subscriber, (provider) =>
                defer(() => {
                    const name = nameOf(provider);
                    runs.push(name);
                    return name === 'http' ? throwError(() => new EthRpcTransportError('no response', undefined)) : of(name);
                })
            )
        );
        expect(result).toBe('wallet');
        expect(runs).toEqual(['http', 'wallet']);
    });

    test('any other failure is thrown as is, without running again', async () => {
        const http = fakeTransport('http', 'ready');
        const wallet = fakeTransport('wallet', 'ready');
        const ethereum = chainOf(
            { http: http.transport, wallet: wallet.transport },
            { calls: ['http', 'wallet'], logs: ['http'] }
        );
        let runs = 0;
        await expect(
            firstValueFrom(
                forCalls$(ethereum, subscriber, () =>
                    defer(() => {
                        runs++;
                        return throwError(() => new Error('execution reverted'));
                    })
                )
            )
        ).rejects.toThrow('execution reverted');
        expect(runs).toBe(1);
    });

    test('with nothing ready, fail at once with every transport\'s state', async () => {
        const http = fakeTransport('http', 'waitingToRetry');
        const ethereum = chainOf({ http: http.transport }, { calls: ['http'] });
        const failure = await firstValueFrom(forCalls$(ethereum, subscriber, () => of('never'))).catch((error: unknown) => error);
        expect(failure).toBeInstanceOf(ConnectionNotReadyError);
        expect((failure as ConnectionNotReadyError).notReady).toEqual([
            { transport: 'ethereum.http', state: { node: 'waitingToRetry', data: { url: http.url } } },
        ]);
    });

    test('several transports for a kind of request and no order given is an error', () => {
        const http = fakeTransport('http', 'ready');
        const wallet = fakeTransport('wallet', 'ready');
        expect(() => chainOf({ http: http.transport, wallet: wallet.transport }, {})).toThrow('give ethereum.order.calls');
    });

    test('with no wallet configured, the chain has no wallet', () => {
        const ethereum = chainOf({}, {});
        expect(ethereum.wallet).toBeUndefined();
    });
});

describe('the chain changes machine', () => {
    /** An http transport whose provider serves `head` as the latest block and `logs` for any range. */
    const fakeHttp = (head: { number: number }, logs: { found: unknown[]; reads: number }) => {
        const http = fakeTransport('http', 'ready');
        const provider = {
            getBlock: async () => ({ ...head }),
            getLogs: async () => {
                logs.reads++;
                return logs.found;
            },
        };
        return { ...http.transport, providerOf: () => provider };
    };

    test('subscribes on the websocket once its pool gives a seat and the node accepts it, and counts each push', async () => {
        const websocket = fakeWebsocket('ready');
        const ethereum = chainOf(
            { http: fakeHttp({ number: 100 }, { found: [], reads: 0 }), websocket: websocket.transport },
            { calls: ['http'], logs: ['http'], subscriptions: ['websocket'] }
        );
        const changes = createChainChangesMachine(ethereum);

        websocket.seatAndAccept();
        const subscribed = await stateWhere(changes, (state) => state.node === 'subscribed' && state.data.acknowledged);
        expect(websocket.asked[0]).toEqual({
            subscription: { subscribeMethod: 'eth_subscribe', params: ['newHeads'], unsubscribeMethod: 'eth_unsubscribe' },
            priority: 'any',
        });
        const before = changesOf(subscribed);
        websocket.push();
        await stateWhere(changes, (state) => state.node === 'subscribed' && changesOf(state) === before + 1);

        changes.stop();
        await expectMachineStopped(changes);
    });

    test('the websocket stopping serving moves it to polling, and it subscribes again once the node accepts the subscription on the new session', async () => {
        const websocket = fakeWebsocket('ready');
        const head = { number: 100 };
        const ethereum = chainOf(
            { http: fakeHttp(head, { found: [], reads: 0 }), websocket: websocket.transport },
            { calls: ['http'], logs: ['http'], subscriptions: ['websocket'] }
        );
        const changes = createChainChangesMachine(ethereum);
        websocket.seatAndAccept();
        await stateWhere(changes, (state) => state.node === 'subscribed' && state.data.acknowledged);

        websocket.moveTo('waitingToRetry');
        const polling = await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 100);
        head.number = 101;
        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 101);

        websocket.moveTo('ready');
        websocket.events$.next({ kind: 'acknowledged' });
        const again = await stateWhere(changes, (state) => state.node === 'subscribed');
        expect(changesOf(again)).toBeGreaterThan(changesOf(polling));
        changes.stop();
    });

    test('its pool giving the seat to another subscription moves it to polling, and a seat back moves it to subscribing', async () => {
        const websocket = fakeWebsocket('ready');
        const ethereum = chainOf(
            { http: fakeHttp({ number: 100 }, { found: [], reads: 0 }), websocket: websocket.transport },
            { calls: ['http'], logs: ['http'], subscriptions: ['websocket'] }
        );
        const changes = createChainChangesMachine(ethereum);
        websocket.seatAndAccept();
        await stateWhere(changes, (state) => state.node === 'subscribed' && state.data.acknowledged);

        websocket.events$.next({ kind: 'noSeat' });
        await stateWhere(changes, (state) => state.node === 'polling');

        websocket.seatAndAccept();
        await stateWhere(changes, (state) => state.node === 'subscribed' && state.data.acknowledged);
        changes.stop();
    });

    test('a subscribe asked for with an `only` support takes an `only` seat', async () => {
        const websocket = fakeWebsocket('ready');
        const ethereum = chainOf(
            { http: fakeHttp({ number: 100 }, { found: [], reads: 0 }), websocket: websocket.transport },
            { calls: ['http'], logs: ['http'], subscriptions: ['websocket'] }
        );
        const changes = createChainChangesMachine(ethereum, undefined, { subscriptions: { only: ['websocket'] } });
        expect(websocket.asked[0]?.priority).toBe('only');
        changes.stop();
    });

    test('a support that takes pushes only through a transport the app did not provide is refused when the machine is made', () => {
        const ethereum = chainOf({ http: fakeHttp({ number: 100 }, { found: [], reads: 0 }) }, { calls: ['http'], logs: ['http'] });
        expect(() => createChainChangesMachine(ethereum, undefined, { only: ['websocket'] })).toThrow(TransportsNotProvidedError);
    });

    test('a wallet that refuses eth_subscribe is recorded, and the machine polls', async () => {
        const wallet = fakeTransport('wallet', 'ready');
        const walletTransport = {
            ...wallet.transport,
            uuid$: of('wallet-uuid'),
            subscriptionsOf: () => ({
                subscription$: () => throwError(() => new SubscriptionRefusedError('eth_subscribe is not supported.', -32601)),
            }),
            metrics$: NEVER,
            warnings$: NEVER,
        };
        const ethereum = chainOf(
            { http: fakeHttp({ number: 100 }, { found: [], reads: 0 }), wallet: walletTransport },
            { calls: ['http'], logs: ['http'], subscriptions: ['wallet'] }
        );
        const changes = createChainChangesMachine(ethereum);

        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 100);
        const nodes = (await statesDuring(changes, 200)).map(({ node }) => node);
        expect(new Set(nodes)).toEqual(new Set(['polling']));
        changes.stop();
    });

    test('with a logs filter, a block holding a matching log is a change, and a gap counts once unread', async () => {
        const head = { number: 100 };
        const logs = { found: [] as unknown[], reads: 0 };
        const ethereum = chainOf({ http: fakeHttp(head, logs) }, { calls: ['http'], logs: ['http'] });
        const changes = createChainChangesMachine(ethereum, { address: QUEUE_ADDRESS });

        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 100);
        head.number = 101;
        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 101 && state.data.changes === 0);
        logs.found = [{}];
        head.number = 102;
        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 102 && state.data.changes === 1);

        const readsBeforeGap = logs.reads;
        head.number = 102 + MAX_BLOCK_RANGE_PER_QUERY + 1;
        await stateWhere(
            changes,
            (state) => state.node === 'polling' && state.data.lastPolled === head.number && state.data.changes === 2
        );
        expect(logs.reads).toBe(readsBeforeGap);
        changes.stop();
    });
});

/** The address whose transactions the Solana tests watch. */
const WATCHED = 'Watched11111111111111111111111111111111111' as Address;

/**
 * A Solana RPC serving `chain.slot` as the finalized slot and `chain.watchedSlot`
 * as the slot of the watched address's newest transaction; `failNext` makes
 * the next request get no response.
 */
function fakeSolanaRpc(chain: { slot: number; watchedSlot?: number; failNext: boolean }) {
    const answer = <T>(value: () => T) => ({
        send: async () => {
            if (chain.failNext) {
                chain.failNext = false;
                throw new SolanaRpcTransportError('The request got no response.', new TypeError('fetch failed'));
            }
            return value();
        },
    });
    return {
        getSlot: () => answer(() => BigInt(chain.slot)),
        getSignaturesForAddress: (address: Address) =>
            answer(() =>
                address === WATCHED && chain.watchedSlot !== undefined ? [{ signature: 'watched', slot: BigInt(chain.watchedSlot) }] : []
            ),
    } as unknown as SolanaRpc;
}

/** A Solana chain over a fake http (`node`) serving `rpc`, and a websocket whose pool the test drives. */
function solanaOf(node: string, rpc: SolanaRpc, websocketNode = 'offline') {
    const http = fakeTransport('http', node);
    const websocket = fakeWebsocket(websocketNode);
    const solana = solanaChain(
        {
            http: { ...http.transport, rpcOf: () => rpc },
            websocket: websocket.transport,
        } as unknown as SolanaTransports,
        20
    );
    return { solana, http, websocket };
}

describe('forSolana$', () => {
    const subscriber = testSubscriber();

    test('runs on the RPC while http is ready, and errors with its state while it is not', async () => {
        const rpc = fakeSolanaRpc({ slot: 7, failNext: false });
        const { solana, http } = solanaOf('ready', rpc);
        expect(await firstValueFrom(forSolana$(solana, subscriber, (served) => of(served === rpc)))).toBe(true);

        http.moveTo('waitingToRetry');
        const failure = await firstValueFrom(forSolana$(solana, subscriber, () => of('never'))).catch((error: unknown) => error);
        expect(failure).toBeInstanceOf(ConnectionNotReadyError);
        expect((failure as ConnectionNotReadyError).notReady).toEqual([
            { transport: 'solana.http', state: { node: 'waitingToRetry', data: { url: http.url } } },
        ]);
    });

    test('a request that got no response errors as unanswered; any other failure is thrown as is', async () => {
        const { solana, http } = solanaOf('ready', fakeSolanaRpc({ slot: 7, failNext: false }));
        const unanswered = await firstValueFrom(
            forSolana$(solana, subscriber, () => throwError(() => new SolanaRpcTransportError('no response', undefined)))
        ).catch((error: unknown) => error);
        expect(unanswered).toBeInstanceOf(ConnectionNotReadyError);
        expect((unanswered as ConnectionNotReadyError).notReady).toEqual([
            { transport: 'solana.http', state: { node: 'ready', data: { url: http.url } }, noResponse: 'no response' },
        ]);

        await expect(
            firstValueFrom(forSolana$(solana, subscriber, () => throwError(() => new Error('account not found'))))
        ).rejects.toThrow('account not found');
    });

    test('with no http configured, every read errors as not configured', async () => {
        const solana = solanaChain({}, 20);
        const failure = await firstValueFrom(forSolana$(solana, subscriber, () => of('never'))).catch((error: unknown) => error);
        expect((failure as ConnectionNotReadyError).notReady).toEqual([{ transport: 'solana.http', notConfigured: true }]);
    });
});

describe('the Solana changes machine', () => {
    test('polls the finalized slot while the websocket is closed: each new slot is a change', async () => {
        const chain = { slot: 100, failNext: false };
        const { solana } = solanaOf('ready', fakeSolanaRpc(chain));
        const changes = createSolanaChangesMachine(solana);

        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 100);
        chain.slot = 101;
        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 101 && state.data.changes === 1);
        changes.stop();
        await expectMachineStopped(changes);
    });

    test('with an address, a new slot is a change only when a transaction mentioning it landed after the last one polled', async () => {
        const chain: { slot: number; watchedSlot?: number; failNext: boolean } = { slot: 100, failNext: false };
        const { solana } = solanaOf('ready', fakeSolanaRpc(chain));
        const changes = createSolanaChangesMachine(solana, { mentions: WATCHED });

        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 100);
        chain.slot = 101;
        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 101 && state.data.changes === 0);
        chain.watchedSlot = 102;
        chain.slot = 102;
        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 102 && state.data.changes === 1);
        chain.slot = 103;
        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 103 && state.data.changes === 1);
        changes.stop();
    });

    test('subscribes for transactions mentioning the address once the websocket\'s pool seats it and the node accepts it, and polls once it stops serving', async () => {
        const chain = { slot: 100, failNext: false };
        const { solana, websocket } = solanaOf('ready', fakeSolanaRpc(chain), 'ready');
        const changes = createSolanaChangesMachine(solana, { mentions: WATCHED });

        websocket.seatAndAccept();
        const subscribed = await stateWhere(changes, (state) => state.node === 'subscribed' && state.data.acknowledged);
        expect(websocket.asked[0]?.subscription).toEqual({
            subscribeMethod: 'logsSubscribe',
            params: [{ mentions: [WATCHED] }, { commitment: 'finalized' }],
            unsubscribeMethod: 'logsUnsubscribe',
        });
        const before = changesOf(subscribed);
        websocket.push();
        await stateWhere(changes, (state) => state.node === 'subscribed' && changesOf(state) === before + 1);

        websocket.moveTo('waitingToRetry');
        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 100);
        changes.stop();
    });

    test('waits in polling while http cannot serve a read, and polls once it can', async () => {
        const chain = { slot: 100, failNext: false };
        const { solana, http } = solanaOf('waitingToRetry', fakeSolanaRpc(chain));
        const changes = createSolanaChangesMachine(solana);

        const waiting = await statesDuring(changes, 100);
        expect(waiting.map(({ node, data }) => [node, 'lastPolled' in data ? data.lastPolled : 'none'])).toEqual([['polling', undefined]]);
        http.moveTo('ready');
        await stateWhere(changes, (state) => state.node === 'polling' && state.data.lastPolled === 100);
        changes.stop();
    });
});

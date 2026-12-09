import { concatMap, filter, firstValueFrom, interval, lastValueFrom, NEVER, take, toArray } from 'rxjs';
import { ethereumWebsocket } from '../../rpc/eth/transport/websocket.js';
import { solanaWebsocket } from '../../rpc/solana/transport/websocket.js';
import { type JsonRpcSubscription } from '../../rpc/connection/transport/websocket/jsonRpc.js';
import {
    EXPECTED_CHAIN_ID,
    EXPECTED_GENESIS_HASH,
    FAST_TIMINGS,
    statesDuring,
    testSubscriber,
    valuesDuring,
    waitForNode,
} from '../testUtils.js';
import { networkProbe, online, type Reply, subscriptionIds, websocketServer } from '../websocketServer.js';

/** The expected chain's id, as a node answers `eth_chainId`. */
const EXPECTED_CHAIN_HEX = `0x${EXPECTED_CHAIN_ID.toString(16)}`;

const ETHEREUM_URL = 'wss://ethereum.test';
const SOLANA_URL = 'wss://solana.test';

/** Ethereum's new heads, as an API method subscribes to them. */
const NEW_HEADS: JsonRpcSubscription = { subscribeMethod: 'eth_subscribe', params: ['newHeads'], unsubscribeMethod: 'eth_unsubscribe' };

/** How an Ethereum node on the expected chain answers: its chain, and whatever else `more` answers. */
const onExpectedChain =
    (more: (method: string) => Reply = () => undefined) =>
    ({ method }: { method: string }): Reply =>
        method === 'eth_chainId' ? { result: EXPECTED_CHAIN_HEX } : more(method);

/**
 * An Ethereum websocket over the server, on the expected chain, with the internet up and no clock.
 *
 * @param server The server.
 * @param settings The URLs and the attempts allowed, besides the fast timings.
 * @returns The running websocket.
 */
function ethereumOver(
    server: ReturnType<typeof websocketServer>,
    settings: { url?: string; urls?: string[]; maxFailedAttempts?: number } = {}
) {
    return ethereumWebsocket(
        { url: settings.urls?.[0] ?? settings.url ?? ETHEREUM_URL, ...settings, WebSocketCtor: server.WebSocketCtor, ...FAST_TIMINGS },
        online,
        networkProbe().probe,
        EXPECTED_CHAIN_ID,
        NEVER
    );
}

describe('websocket connection', () => {
    test('an Ethereum websocket on another chain is wrongNetwork, says which, and rechecks on a fresh socket until it is right', async () => {
        let chainId = '0x1';
        const server = websocketServer(({ method }) => (method === 'eth_chainId' ? { result: chainId } : undefined));
        const websocket = ethereumOver(server);

        const wrong = await waitForNode(websocket.connection,'wrongNetwork');
        expect(wrong.data).toEqual(
            expect.objectContaining({ url: ETHEREUM_URL, found: '1', expected: EXPECTED_CHAIN_ID.toString() })
        );
        chainId = EXPECTED_CHAIN_HEX;
        const ready = await waitForNode(websocket.connection,'ready');
        expect(ready.data).toEqual(expect.objectContaining({ url: ETHEREUM_URL }));
        expect(server.sockets.length).toBeGreaterThan(1);
        websocket.socket.complete();
    });

    test('a Solana websocket, whose chain the configuration gives, is ready once its socket opens and its probe passes, with no subscription made to check it', async () => {
        const server = websocketServer(() => undefined);
        const websocket = solanaWebsocket(
            { url: SOLANA_URL, WebSocketCtor: server.WebSocketCtor, ...FAST_TIMINGS },
            online,
            networkProbe().probe,
            EXPECTED_GENESIS_HASH,
            NEVER
        );

        await waitForNode(websocket.connection,'ready');
        const asked = server.received.filter(({ id }) => id !== 'heartbeat').map(({ method }) => method);
        expect(asked).toEqual([]);
        websocket.socket.complete();
    });

    test('a quiet Solana websocket on a node that leaves methods it does not serve unanswered, as Helius leaves ping, stays ready on one socket: its heartbeat is getHealth', async () => {
        const server = websocketServer(({ method }) => (method === 'getHealth' ? { result: 'ok' } : 'noReply'));
        const websocket = solanaWebsocket(
            { url: SOLANA_URL, WebSocketCtor: server.WebSocketCtor, ...FAST_TIMINGS },
            online,
            networkProbe().probe,
            EXPECTED_GENESIS_HASH,
            NEVER
        );

        await waitForNode(websocket.connection, 'ready');
        const quiet = await statesDuring(websocket.connection, 1_000);

        expect(new Set(quiet.map(({ node }) => node))).toEqual(new Set(['ready']));
        expect(server.sockets.length).toBe(1);
        expect(new Set(server.received.filter(({ id }) => id === 'heartbeat').map(({ method }) => method))).toEqual(
            new Set(['getHealth'])
        );
        websocket.socket.complete();
    });

    test('a heartbeat answered with an error still proves the socket alive: the node answered', async () => {
        const server = websocketServer(({ method }) =>
            method === 'getHealth' ? { error: { code: -32005, message: 'Node is unhealthy' } } : 'noReply'
        );
        const websocket = solanaWebsocket(
            { url: SOLANA_URL, WebSocketCtor: server.WebSocketCtor, ...FAST_TIMINGS },
            online,
            networkProbe().probe,
            EXPECTED_GENESIS_HASH,
            NEVER
        );

        await waitForNode(websocket.connection, 'ready');
        const quiet = await statesDuring(websocket.connection, 1_000);

        expect(new Set(quiet.map(({ node }) => node))).toEqual(new Set(['ready']));
        expect(server.sockets.length).toBe(1);
        websocket.socket.complete();
    });

    test('a node that never replies waits to retry, gives up once the attempts allowed run out, and retry connects again', async () => {
        const server = websocketServer(onExpectedChain());
        server.silent.on = true;
        const websocket = ethereumOver(server, { maxFailedAttempts: 2 });

        await waitForNode(websocket.connection,'waitingToRetry');
        await waitForNode(websocket.connection,'gaveUp');
        server.silent.on = false;
        websocket.socket.retry();
        await waitForNode(websocket.connection,'ready');
        websocket.socket.complete();
    });

    test('a quiet socket pings once nothing has been received for an interval, stays ready while the node replies, and waits to retry once it stops replying', async () => {
        const server = websocketServer(onExpectedChain());
        const websocket = ethereumOver(server);

        await waitForNode(websocket.connection,'ready');
        const quiet = await statesDuring(websocket.connection, 500);
        expect(new Set(quiet.map(({ node }) => node))).toEqual(new Set(['ready']));
        expect(server.received.some(({ id, method }) => id === 'heartbeat' && method === 'eth_chainId')).toBe(true);

        const dropped = waitForNode(websocket.connection,'waitingToRetry');
        server.silent.on = true;
        await dropped;
        websocket.socket.complete();
    });

    test('a socket receiving traffic sends no pings: what it receives proves it alive', async () => {
        const server = websocketServer(onExpectedChain((method) => (method === 'eth_blockNumber' ? { result: '0x10' } : undefined)));
        const websocket = ethereumOver(server);
        await waitForNode(websocket.connection,'ready');
        const client = websocket.clientOf(ETHEREUM_URL, testSubscriber());
        const before = server.received.length;

        // A reply every 40 ms, more often than the 100 ms heartbeat interval.
        await lastValueFrom(
            interval(40).pipe(
                take(12),
                concatMap(() => client.request$('eth_blockNumber', []))
            )
        );

        expect(server.received.slice(before).map(({ id }) => id)).not.toContain('heartbeat');
        websocket.socket.complete();
    });

    test('a subscription asks the pool for a seat, gets one, and is made on the socket', async () => {
        const subscriptions = subscriptionIds();
        const server = websocketServer((request, socket) =>
            request.method === 'eth_chainId'
                ? { result: EXPECTED_CHAIN_HEX }
                : request.method === 'eth_subscribe'
                  ? subscriptions.subscribe(socket)
                  : undefined
        );
        const websocket = ethereumOver(server);
        await waitForNode(websocket.connection,'ready');

        const events = firstValueFrom(
            websocket.clientOf(ETHEREUM_URL, testSubscriber()).subscription$(NEW_HEADS, 'any').pipe(take(2), toArray())
        );

        expect(await events).toEqual([{ kind: 'hasSeat' }, { kind: 'acknowledged' }]);
        expect(subscriptions.ids).toEqual([{ id: '0x1', socket: 0 }]);
        websocket.socket.complete();
    });

    test('a reconnect makes the subscription again on the new socket, and sends no unsubscribe there for the old one', async () => {
        const subscriptions = subscriptionIds();
        const server = websocketServer((request, socket) =>
            request.method === 'eth_chainId'
                ? { result: EXPECTED_CHAIN_HEX }
                : request.method === 'eth_subscribe'
                  ? subscriptions.subscribe(socket)
                  : undefined
        );
        const websocket = ethereumOver(server);
        await waitForNode(websocket.connection,'ready');
        const acknowledged$ = websocket
            .clientOf(ETHEREUM_URL, testSubscriber())
            .subscription$(NEW_HEADS, 'any')
            .pipe(filter(({ kind }) => kind === 'acknowledged'));

        // Someone keeps listening throughout, so the subscription on the new socket stays wanted.
        const listening = acknowledged$.subscribe();
        const twice = firstValueFrom(acknowledged$.pipe(take(2), toArray()));
        await firstValueFrom(acknowledged$);
        server.sockets[0].drop();
        await twice;

        // Ids are each socket's own: the old subscription's id on the new socket would be someone else's.
        expect(server.received.filter(({ socket, method }) => socket === 1 && method === 'eth_unsubscribe')).toEqual([]);
        expect(server.received.filter(({ method }) => method === 'eth_subscribe').map(({ socket }) => socket)).toEqual([0, 1]);
        listening.unsubscribe();
        websocket.socket.complete();
    });

    test('a subscribe that gets no reply is not accepted, and is made again on the same socket until the node accepts it', async () => {
        let subscribes = 0;
        const server = websocketServer(
            onExpectedChain((method) => (method === 'eth_subscribe' ? (subscribes++ === 0 ? 'noReply' : { result: '0x1' }) : undefined))
        );
        const websocket = ethereumOver(server);
        await waitForNode(websocket.connection,'ready');

        const events = await firstValueFrom(
            websocket
                .clientOf(ETHEREUM_URL, testSubscriber())
                .subscription$(NEW_HEADS, 'any')
                .pipe(
                    filter(({ kind }) => kind !== 'hasSeat'),
                    take(2),
                    toArray()
                )
        );

        expect(events).toEqual([{ kind: 'unacknowledged' }, { kind: 'acknowledged' }]);
        expect(subscribes).toBe(2);
        expect(new Set(server.received.filter(({ method }) => method === 'eth_subscribe').map(({ socket }) => socket))).toEqual(
            new Set([0])
        );
        websocket.socket.complete();
    }, 15_000);

    test('a dropped socket waits to retry, then connects again on a fresh socket', async () => {
        const server = websocketServer(onExpectedChain());
        const websocket = ethereumOver(server);

        await waitForNode(websocket.connection,'ready');
        const reconnected = waitForNode(websocket.connection,'waitingToRetry');
        server.sockets[server.sockets.length - 1].drop();
        await reconnected;
        await waitForNode(websocket.connection,'ready');
        expect(server.sockets.length).toBe(2);
        websocket.socket.complete();
    });

    test('each second counts the messages in and out of the socket by kind: pushes, replies and pongs in, requests, subscribes, unsubscribes and pings out', async () => {
        const subscriptions = subscriptionIds();
        const server = websocketServer((request, socket) =>
            request.method === 'eth_chainId'
                ? { result: EXPECTED_CHAIN_HEX }
                : request.method === 'eth_subscribe'
                  ? subscriptions.subscribe(socket)
                  : request.method === 'eth_blockNumber'
                    ? { result: '0x10' }
                    : undefined
        );
        const websocket = ethereumOver(server);
        await waitForNode(websocket.connection,'ready');
        const seconds = valuesDuring(websocket.messagesPerSecond$, 2_500);

        const client = websocket.clientOf(ETHEREUM_URL, testSubscriber());
        const acknowledged = firstValueFrom(client.subscription$(NEW_HEADS, 'any').pipe(filter(({ kind }) => kind === 'acknowledged')));
        const listening = client.subscription$(NEW_HEADS, 'any').subscribe();
        await acknowledged;
        await firstValueFrom(client.request$('eth_blockNumber', []));
        server.notify('0x1', { number: '0x10' });
        server.notify('0x1', { number: '0x11' });

        const total = (await seconds).reduce(
            (sum, second) => ({
                pushes: sum.pushes + second.received.pushes,
                replies: sum.replies + second.received.replies,
                requests: sum.requests + second.sent.requests,
                subscribes: sum.subscribes + second.sent.subscribes,
            }),
            { pushes: 0, replies: 0, requests: 0, subscribes: 0 }
        );
        expect(total.pushes).toBe(2);
        expect(total.subscribes).toBe(1);
        expect(total.requests).toBeGreaterThanOrEqual(1);
        expect(total.replies).toBeGreaterThanOrEqual(2);
        listening.unsubscribe();
        websocket.socket.complete();
    });
});

describe('websocket fallback providers', () => {
    const FIRST = 'wss://first.test';
    const SECOND = 'wss://second.test';

    test('an endpoint that is down is left for the next one in the list, and the socket follows it', async () => {
        const server = websocketServer(onExpectedChain());
        server.downUrls.add(FIRST);
        const websocket = ethereumOver(server, { urls: [FIRST, SECOND] });

        const ready = await waitForNode(websocket.connection,'ready');

        expect(ready.data).toEqual(expect.objectContaining({ url: SECOND }));
        expect(server.sockets.map(({ url }) => url).slice(0, 2)).toEqual([FIRST, SECOND]);
        expect(await firstValueFrom(websocket.socket.url$)).toBe(SECOND);
        websocket.socket.complete();
    });

    test('moving on to the next endpoint is not a failure of its own: the first attempt there connects', async () => {
        const server = websocketServer(onExpectedChain());
        server.downUrls.add(FIRST);
        const websocket = ethereumOver(server, { urls: [FIRST, SECOND] });

        await waitForNode(websocket.connection,'ready');

        // One lost socket at the first endpoint, then one socket at the second that serves.
        expect(server.sockets.map(({ url }) => url)).toEqual([FIRST, SECOND]);
        websocket.socket.complete();
    });

    test('the attempts allowed apply to each endpoint: with every endpoint down, it gives up once each has had them', async () => {
        const server = websocketServer(onExpectedChain());
        server.downUrls.add(FIRST);
        server.downUrls.add(SECOND);
        const websocket = ethereumOver(server, { urls: [FIRST, SECOND], maxFailedAttempts: 2 });

        await waitForNode(websocket.connection,'gaveUp');

        expect(server.sockets.map(({ url }) => url)).toEqual([FIRST, SECOND, FIRST, SECOND]);
        websocket.socket.complete();
    });

    test('after giving up, retry starts again from the first endpoint', async () => {
        const server = websocketServer(onExpectedChain());
        server.downUrls.add(FIRST);
        server.downUrls.add(SECOND);
        const websocket = ethereumOver(server, { urls: [FIRST, SECOND], maxFailedAttempts: 1 });
        await waitForNode(websocket.connection,'gaveUp');

        server.downUrls.clear();
        websocket.socket.retry();
        const ready = await waitForNode(websocket.connection,'ready');

        expect(ready.data).toEqual(expect.objectContaining({ url: FIRST }));
        websocket.socket.complete();
    });

    test('a subscription follows the socket to the next endpoint and is made there', async () => {
        const subscriptions = subscriptionIds();
        const server = websocketServer((request, socket) =>
            request.method === 'eth_chainId'
                ? { result: EXPECTED_CHAIN_HEX }
                : request.method === 'eth_subscribe'
                  ? subscriptions.subscribe(socket)
                  : undefined
        );
        const websocket = ethereumOver(server, { urls: [FIRST, SECOND] });
        await waitForNode(websocket.connection,'ready');
        const machine = testSubscriber();
        const madeAtFirst = firstValueFrom(
            websocket.clientOf(FIRST, machine).subscription$(NEW_HEADS, 'any').pipe(filter(({ kind }) => kind === 'acknowledged'))
        );
        await madeAtFirst;

        // The first endpoint goes down: its socket is lost, and every new one to it too.
        server.downUrls.add(FIRST);
        server.sockets[0].drop();
        await waitForNode(websocket.connection,'ready');
        await firstValueFrom(
            websocket.clientOf(SECOND, machine).subscription$(NEW_HEADS, 'any').pipe(filter(({ kind }) => kind === 'acknowledged'))
        );

        expect(server.received.filter(({ method }) => method === 'eth_subscribe').map(({ url }) => url)).toContain(SECOND);
        websocket.socket.complete();
    });
});

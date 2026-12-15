import { jest } from '@jest/globals';
import { BehaviorSubject, filter, firstValueFrom, map, type Observable, take, toArray } from 'rxjs';
import { ethereumWebsocket } from '../../rpc/eth/transport/websocket.js';
import { type JsonRpcSubscription } from '../../rpc/connection/transport/websocket/jsonRpc.js';
import { type SeatPriority } from '../../rpc/connection/transport/websocket/seatPool.js';
import { isExactStructure, isString } from '../../utils/validation/index.js';
import { EXPECTED_CHAIN_ID, FAST_TIMINGS, testSubscriber, waitForNode } from '../testUtils.js';
import { networkProbe, online, type Reply, type ServerSocket, websocketServer } from '../websocketServer.js';

const URL = 'wss://ethereum.test';

/** The expected chain's id, as a node answers `eth_chainId`. */
const EXPECTED_CHAIN_HEX = `0x${EXPECTED_CHAIN_ID.toString(16)}`;

/** reth's refusal of a subscribe over its limit: `-32006` "Too many subscriptions on the connection". */
const TOO_MANY_SUBSCRIPTIONS: Reply = { error: { code: -32006, message: 'Too many subscriptions on the connection' } };

/** How long the channel has to go without a cut before it counts as not cut recently (the pool's quiet window). */
const QUIET_WINDOW_MS = 90_000;

/**
 * A push as this spec's node sends it: the block it is about.
 *
 * @param sent A push as the node sent it.
 * @returns The push, or `undefined` for one of another shape.
 */
const decodeTestPush = (sent: unknown) => (isExactStructure(sent, { blockNumber: isString }) ? sent : undefined);

/**
 * One subscription per name, each told apart by its params: a log subscription on the address the name gives.
 *
 * @param name The subscription's name.
 * @returns What to subscribe to.
 */
const logsOf = (name: string): JsonRpcSubscription => ({
    subscribeMethod: 'eth_subscribe',
    params: ['logs', { address: name }],
    unsubscribeMethod: 'eth_unsubscribe',
});

/**
 * An Ethereum node behind a websocket that accepts subscribes until `accept(count)` says no, then refuses them as
 * reth does over its limit. Each subscription gets an id of its own, kept by its name, so the test can push for it.
 *
 * @param accept Whether to accept a subscribe, given how many are open on its socket.
 * @returns The server, and the id each named subscription got on its newest socket.
 */
function nodeWithLimit(accept: (open: number) => boolean = () => true) {
    const idByName = new Map<string, string>();
    const openBySocket = new Map<number, number>();
    let ids = 0;
    const server = websocketServer((request, socket: ServerSocket) => {
        if (request.method === 'eth_chainId') return { result: EXPECTED_CHAIN_HEX };
        if (request.method === 'eth_unsubscribe') {
            openBySocket.set(socket.index, (openBySocket.get(socket.index) ?? 1) - 1);
            return { result: true };
        }
        if (request.method !== 'eth_subscribe') return undefined;
        const open = openBySocket.get(socket.index) ?? 0;
        if (!accept(open)) return TOO_MANY_SUBSCRIPTIONS;
        openBySocket.set(socket.index, open + 1);
        const id = `0x${(++ids).toString(16)}`;
        // `logsOf` names each subscription by its filter's address.
        const logsFilter = request.params[1];
        if (isExactStructure(logsFilter, { address: isString })) idByName.set(logsFilter.address, id);
        return { result: id };
    });
    return { server, idByName };
}

/**
 * An Ethereum websocket over the server, its pool measuring lag against `chainPosition$`, with a network probe whose
 * forced check passes while `internet.up`.
 *
 * @param server The server.
 * @param chainPosition$ The chain's current block, as its clock would give it.
 * @returns The running websocket, the internet switch, and the network probe the switch drives.
 */
function websocketOver(server: ReturnType<typeof websocketServer>, chainPosition$: Observable<bigint> = new BehaviorSubject(0n)) {
    const { internet, probe } = networkProbe();
    const websocket = ethereumWebsocket(
        { url: URL, WebSocketCtor: server.WebSocketCtor, ...FAST_TIMINGS },
        online,
        probe,
        EXPECTED_CHAIN_ID,
        chainPosition$
    );
    return { websocket, internet, probe };
}

/**
 * One subscription asking for a seat, for as long as the test holds it, with every event it sees so far.
 *
 * @param websocket The websocket.
 * @param name The subscription's name.
 * @param priority Its seat priority.
 * @returns Its events as they come, its latest seat, and `stop()`.
 */
function asking(websocket: ReturnType<typeof ethereumWebsocket>, name: string, priority: SeatPriority = 'any') {
    const machine = testSubscriber();
    const events$ = websocket.clientOf(URL, machine).subscription$(logsOf(name), decodeTestPush, priority);
    const seats$ = new BehaviorSubject<'hasSeat' | 'noSeat' | undefined>(undefined);
    const acknowledgements$ = new BehaviorSubject(0);
    const subscription = events$.subscribe({
        next: (event) => {
            if (event.kind === 'hasSeat' || event.kind === 'noSeat') seats$.next(event.kind);
            if (event.kind === 'acknowledged') acknowledgements$.next(acknowledgements$.value + 1);
        },
        error: () => undefined,
    });
    return {
        machine,
        /** Resolves once the subscription's seat is `seat`. */
        seated: (seat: 'hasSeat' | 'noSeat') => firstValueFrom(seats$.pipe(filter((now) => now === seat))),
        /** Resolves once the node has accepted it on as many sockets as `times`. */
        accepted: (times = 1) => firstValueFrom(acknowledgements$.pipe(filter((count) => count >= times))),
        stop: () => subscription.unsubscribe(),
    };
}

/**
 * The pool's latest assumed max subscription count, once its next second's measurements come.
 *
 * @param websocket The websocket.
 * @returns The count.
 */
const assumedMaxSubscriptionCount = (websocket: ReturnType<typeof ethereumWebsocket>) =>
    firstValueFrom(websocket.metrics$.pipe(map((metrics) => metrics.assumedMaxSubscriptionCount)));

describe('seat pool: the count', () => {
    test('a subscribe refused for too many subscriptions is a cut: the count becomes how many were open, and the one refused loses its seat', async () => {
        const { server } = nodeWithLimit((open) => open < 2);
        const { websocket } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');

        const first = asking(websocket, 'first');
        await first.accepted();
        const second = asking(websocket, 'second');
        await second.accepted();
        const third = asking(websocket, 'third');

        await third.seated('noSeat');
        expect(await assumedMaxSubscriptionCount(websocket)).toBe(2);
        // The two the node accepted keep their seats.
        await first.seated('hasSeat');
        await second.seated('hasSeat');
        [first, second, third].forEach(({ stop }) => stop());
        websocket.socket.complete();
    }, 15_000);

    test('an `only` subscription that asks when the count leaves it no seat gets none, and the endpoint is named in a warning', async () => {
        const { server } = nodeWithLimit((open) => open < 1);
        const { websocket } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');
        const warning = firstValueFrom(websocket.warnings$);

        const keeper = asking(websocket, 'keeper', 'only');
        await keeper.accepted();
        const refused = asking(websocket, 'refused', 'any');
        await refused.seated('noSeat');
        const late = asking(websocket, 'late', 'only');

        await late.seated('noSeat');
        expect(await warning).toEqual({ url: URL, constraintExceeded: 'subscriptionCount', machines: [late.machine] });
        await keeper.seated('hasSeat');
        [keeper, refused, late].forEach(({ stop }) => stop());
        websocket.socket.complete();
    }, 15_000);

    test('a socket closed with no reason while the internet is up, with no lag growing, is a cut for the count: one fewer than were open', async () => {
        const { server } = nodeWithLimit();
        const { websocket } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');
        const first = asking(websocket, 'first');
        const second = asking(websocket, 'second');
        await first.accepted();
        await second.accepted();

        server.sockets[0].drop('lostWithoutCloseFrame');

        await waitForNode(websocket.connection,'overwhelmed');
        expect(await assumedMaxSubscriptionCount(websocket)).toBe(1);
        // One of the two waits without a seat; the other is made again on the new socket.
        const seats = await Promise.race([
            first.seated('noSeat').then(() => 'first'),
            second.seated('noSeat').then(() => 'second'),
        ]);
        expect(['first', 'second']).toContain(seats);
        [first, second].forEach(({ stop }) => stop());
        websocket.socket.complete();
    }, 15_000);

    test('a socket closed with no reason while the internet is down cuts nothing: every subscription is made again on the next socket', async () => {
        const { server } = nodeWithLimit();
        const { websocket, internet, probe } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');
        const first = asking(websocket, 'first');
        const second = asking(websocket, 'second');
        await first.accepted();
        await second.accepted();

        // The internet stays down until the pool's check of the network has found it down.
        internet.up = false;
        server.sockets[0].drop('lostWithoutCloseFrame');
        await waitForNode(probe, 'disconnected');
        internet.up = true;

        await first.accepted(2);
        const subscribesOnSecondSocket = () =>
            server.received.filter(({ method, socket }) => method === 'eth_subscribe' && socket === 1).length;
        await firstValueFrom(websocket.metrics$.pipe(filter(() => subscribesOnSecondSocket() === 2)));
        expect(await assumedMaxSubscriptionCount(websocket)).toBe(Infinity);
        [first, second].forEach(({ stop }) => stop());
        websocket.socket.complete();
    }, 15_000);
});

describe('seat pool: pushes', () => {
    test('a socket closed with no reason after its pushes fell behind the chain is a cut for pushes: the busiest `any` loses its seat, and the count stays', async () => {
        const { server, idByName } = nodeWithLimit();
        const chainPosition$ = new BehaviorSubject(100n);
        const { websocket } = websocketOver(server, chainPosition$);
        await waitForNode(websocket.connection,'ready');
        const busy = asking(websocket, 'busy');
        const quiet = asking(websocket, 'quiet');
        await busy.accepted();
        await quiet.accepted();

        // Both push about block 100 while the chain is at 100: no lag. The busy one pushes far more.
        for (let push = 0; push < 8; push++) server.notify(idByName.get('busy') ?? '', { blockNumber: '0x64' });
        server.notify(idByName.get('quiet') ?? '', { blockNumber: '0x64' });
        // A second for the pushes to be counted, then the chain moves on while the pushes stay behind.
        await firstValueFrom(websocket.metrics$.pipe(filter(({ pushesPerSecond }) => pushesPerSecond > 0)));
        chainPosition$.next(110n);
        await firstValueFrom(websocket.metrics$.pipe(filter(({ greatestLag }) => greatestLag !== undefined && greatestLag >= 10n)));

        server.sockets[0].drop('lostWithoutCloseFrame');

        await busy.seated('noSeat');
        await quiet.seated('hasSeat');
        await waitForNode(websocket.connection,'overwhelmed');
        expect(await assumedMaxSubscriptionCount(websocket)).toBe(Infinity);
        [busy, quiet].forEach(({ stop }) => stop());
        websocket.socket.complete();
    }, 20_000);

    test('lag within what the clock alone explains is no growth: the cut is for the count', async () => {
        const { server, idByName } = nodeWithLimit();
        const chainPosition$ = new BehaviorSubject(100n);
        const { websocket } = websocketOver(server, chainPosition$);
        await waitForNode(websocket.connection,'ready');
        const first = asking(websocket, 'first');
        const second = asking(websocket, 'second');
        await first.accepted();
        await second.accepted();

        server.notify(idByName.get('first') ?? '', { blockNumber: '0x64' });
        server.notify(idByName.get('second') ?? '', { blockNumber: '0x64' });
        await firstValueFrom(websocket.metrics$.pipe(filter(({ greatestLag }) => greatestLag === 0n)));
        // Two blocks: what two readings of a clock within one block of the chain can differ by.
        chainPosition$.next(102n);

        server.sockets[0].drop('lostWithoutCloseFrame');

        await waitForNode(websocket.connection,'overwhelmed');
        expect(await assumedMaxSubscriptionCount(websocket)).toBe(1);
        [first, second].forEach(({ stop }) => stop());
        websocket.socket.complete();
    }, 20_000);

    test('the endpoint saying the pushes are too much is a cut for pushes: the busiest `any` loses its seat, never an `only`', async () => {
        const { server, idByName } = nodeWithLimit();
        const { websocket } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');
        const essential = asking(websocket, 'essential', 'only');
        const heavy = asking(websocket, 'heavy');
        const light = asking(websocket, 'light');
        await essential.accepted();
        await heavy.accepted();
        await light.accepted();
        for (let push = 0; push < 20; push++) server.notify(idByName.get('essential') ?? '', { blockNumber: '0x1' });
        for (let push = 0; push < 8; push++) server.notify(idByName.get('heavy') ?? '', { blockNumber: '0x1' });
        server.notify(idByName.get('light') ?? '', { blockNumber: '0x1' });
        await firstValueFrom(websocket.metrics$.pipe(filter(({ pushesPerSecond }) => pushesPerSecond > 0)));

        // dRPC's unsolicited code 36.
        server.current()?.push({ jsonrpc: '2.0', error: { code: 36, message: 'Subscription limit exceeded' } });

        await heavy.seated('noSeat');
        await essential.seated('hasSeat');
        await light.seated('hasSeat');
        [essential, heavy, light].forEach(({ stop }) => stop());
        websocket.socket.complete();
    }, 20_000);

    test('when only `only` subscriptions are on the channel at a cut for pushes, none is cut, and a warning names them', async () => {
        const { server, idByName } = nodeWithLimit();
        const { websocket } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');
        const warning = firstValueFrom(websocket.warnings$);
        const essential = asking(websocket, 'essential', 'only');
        await essential.accepted();
        server.notify(idByName.get('essential') ?? '', { blockNumber: '0x1' });

        server.current()?.push({ jsonrpc: '2.0', error: { code: 36, message: 'Subscription limit exceeded' } });

        expect(await warning).toEqual({ url: URL, constraintExceeded: 'pushes', machines: [essential.machine] });
        await essential.seated('hasSeat');
        essential.stop();
        websocket.socket.complete();
    }, 15_000);
});

describe('seat pool: seats come back', () => {
    afterEach(() => jest.useRealTimers());

    test('once the quiet window passes after a cut for pushes, the busiest subscription moved off gets its seat back', async () => {
        jest.useFakeTimers({ advanceTimers: true });
        const { server, idByName } = nodeWithLimit();
        const { websocket } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');
        const heavy = asking(websocket, 'heavy');
        const light = asking(websocket, 'light');
        await heavy.accepted();
        await light.accepted();
        for (let push = 0; push < 8; push++) server.notify(idByName.get('heavy') ?? '', { blockNumber: '0x1' });
        await firstValueFrom(websocket.metrics$.pipe(filter(({ pushesPerSecond }) => pushesPerSecond > 0)));
        server.current()?.push({ jsonrpc: '2.0', error: { code: 36, message: 'Subscription limit exceeded' } });
        await heavy.seated('noSeat');

        await jest.advanceTimersByTimeAsync(QUIET_WINDOW_MS + 1_000);

        await heavy.seated('hasSeat');
        [heavy, light].forEach(({ stop }) => stop());
        websocket.socket.complete();
    }, 30_000);

    test('once the quiet window passes after a cut for the count, the count goes up by one while a subscription waits for a seat', async () => {
        jest.useFakeTimers({ advanceTimers: true });
        let limit = 1;
        const { server } = nodeWithLimit((open) => open < limit);
        const { websocket } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');
        const first = asking(websocket, 'first');
        await first.accepted();
        const waiting = asking(websocket, 'waiting');
        await waiting.seated('noSeat');
        expect(await assumedMaxSubscriptionCount(websocket)).toBe(1);

        limit = 2;
        await jest.advanceTimersByTimeAsync(QUIET_WINDOW_MS + 1_000);

        await waiting.seated('hasSeat');
        await waiting.accepted();
        expect(await assumedMaxSubscriptionCount(websocket)).toBe(2);
        [first, waiting].forEach(({ stop }) => stop());
        websocket.socket.complete();
    }, 30_000);

    test('with no subscription waiting, the count stays where the cut left it', async () => {
        jest.useFakeTimers({ advanceTimers: true });
        const { server } = nodeWithLimit((open) => open < 1);
        const { websocket } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');
        const first = asking(websocket, 'first');
        await first.accepted();
        const refused = asking(websocket, 'refused');
        await refused.seated('noSeat');
        refused.stop();

        await jest.advanceTimersByTimeAsync(QUIET_WINDOW_MS + 1_000);

        expect(await assumedMaxSubscriptionCount(websocket)).toBe(1);
        first.stop();
        websocket.socket.complete();
    }, 30_000);
});

describe('seat pool: per-subscription measurements', () => {
    test('each second\'s metrics count the pushes on the channel and the seats', async () => {
        const { server, idByName } = nodeWithLimit();
        const { websocket } = websocketOver(server);
        await waitForNode(websocket.connection,'ready');
        const first = asking(websocket, 'first');
        await first.accepted();

        const seconds = firstValueFrom(
            websocket.metrics$.pipe(
                filter(({ pushesPerSecond }) => pushesPerSecond > 0),
                take(1),
                toArray()
            )
        );
        for (let push = 0; push < 3; push++) server.notify(idByName.get('first') ?? '', { blockNumber: '0x1' });

        const [second] = await seconds;
        expect(second).toEqual(
            expect.objectContaining({ seatRequests: 1, subscriptionsWithASeat: 1, sessionSubscriptions: 1, pushesPerSecond: 3 })
        );
        first.stop();
        websocket.socket.complete();
    }, 15_000);
});

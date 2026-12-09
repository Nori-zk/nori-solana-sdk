import { firstValueFrom, NEVER, Subject, take, toArray } from 'rxjs';
import { createOperatorMachine, LAGGING_MIN_SAMPLES } from '../../bridgeState/operator.impl.js';
import { RecentBridgeUpdatesGraph } from '../../bridgeState/recentBridgeUpdates.js';
import { type BridgeUpdate } from '../../rpc/solana/bridgeUpdates.js';
import {
    createFakeEthereumProvider,
    createFakeSolanaRpc,
    createTestConnections,
    nodesUntil,
    statesDuring,
    waitForNode,
} from '../testUtils.js';

/**
 * Bridge updates landed `everySeconds` apart (each off by up to `jitterSeconds`, alternately), the newest at
 * `newestAtSeconds`, oldest first.
 *
 * @param count How many.
 * @param everySeconds The usual time between landings.
 * @param newestAtSeconds When the newest landed, in unix seconds.
 * @param jitterSeconds How far each landing is off the usual time.
 * @returns The updates.
 */
function updatesLanded(count: number, everySeconds: number, newestAtSeconds: number, jitterSeconds = 0): BridgeUpdate[] {
    return Array.from({ length: count }, (_, index) => {
        const fromNewest = count - 1 - index;
        const jitter = index === count - 1 ? 0 : (index % 2 === 0 ? 1 : -1) * jitterSeconds;
        return {
            signature: `update-${index}`,
            slot: 1_000 + index,
            blockTime: newestAtSeconds - fromNewest * everySeconds + jitter,
            outputSlot: BigInt(100 + index),
        };
    });
}

/** Now, in unix seconds. */
const nowSeconds = () => Date.now() / 1000;

/** Both test chains, connected, and the operator machine over recent bridge updates the test sets. */
async function setUp() {
    const ethereum = createFakeEthereumProvider([], { latestBlock: 1_000 });
    const solana = await createFakeSolanaRpc([]);
    const test = createTestConnections(ethereum.provider, solana.rpc);
    await waitForNode(test.solanaConnection, 'ready');
    // The recent bridge updates machine, holding each list of updates the test sets.
    const held$ = new Subject<BridgeUpdate[]>();
    const recent = RecentBridgeUpdatesGraph.implement({
        pastBridgeUpdatesRead: { $: () => held$, next: (updates) => ({ updates, historyEnded: false }) },
        anotherBridgeUpdateLanded: { $: () => held$, next: (updates) => ({ updates, historyEnded: false }) },
        rpcDependencyBecameUnavailable: { $: () => NEVER, next: (_unavailable: never, _dest, source) => ({ ...source, unavailableRpcDependencies$: NEVER }) },
    })
        .close()
        .start('undetermined');
    const operator = createOperatorMachine(test.connections, recent);
    return {
        ...test,
        operator,
        /** Stops the recent bridge updates machine, then the test connections. */
        close: () => {
            recent.stop();
            test.close();
        },
        /** The recent bridge updates machine holds `updates`, oldest first. */
        holding: (updates: BridgeUpdate[]) =>
            held$.next(updates),
    };
}

/** Enough updates for lagging to exist: one more than the samples it needs. */
const ENOUGH = LAGGING_MIN_SAMPLES + 1;

describe('the operators: progressing or lagging', () => {
    test('undetermined until the recent updates are read', async () => {
        const { operator, close } = await setUp();
        const states = await statesDuring(operator, 100);
        expect(new Set(states.map(({ node }) => node))).toEqual(new Set(['undetermined']));
        operator.stop();
        close();
    });

    test('progressing once one complete cycle is seen, even before lagging can exist', async () => {
        const { operator, holding, close } = await setUp();
        holding(updatesLanded(2, 60, nowSeconds()));
        await waitForNode(operator, 'progressing');
        operator.stop();
        close();
    });

    test('with too few samples it never lags, however late the next update is', async () => {
        const { operator, holding, close } = await setUp();
        holding(updatesLanded(LAGGING_MIN_SAMPLES, 60, nowSeconds() - 3_600, 5));
        await waitForNode(operator, 'progressing');
        const states = await statesDuring(operator, 200);
        expect(states.map(({ node }) => node)).not.toContain('lagging');
        operator.stop();
        close();
    });

    test('lagging once the next update is past its mean by more than two standard deviations, carrying when it was due and the usual time', async () => {
        const { operator, holding, close } = await setUp();
        // Every 60 s, give or take 5 s; the newest landed 10 minutes ago.
        holding(updatesLanded(ENOUGH, 60, nowSeconds() - 600, 5));

        const lagging = await waitForNode(operator, 'lagging');
        expect(lagging.data.meanMs).toBeCloseTo(60_000, -3);
        expect(lagging.data.sdMs).toBeGreaterThan(0);
        expect(lagging.data.dueAtMs).toBeLessThan(Date.now());
        const offAverageSd = await firstValueFrom(lagging.data.offAverageSd$);
        expect(offAverageSd).toBeGreaterThan(2);
        const [first, second] = await firstValueFrom(lagging.data.offAverageMs$.pipe(take(2), toArray()));
        expect(second).toBeGreaterThan(first);
        operator.stop();
        close();
    }, 10_000);

    test('crosses into lagging once the lagging time passes, from progressing', async () => {
        const { operator, holding, close } = await setUp();
        // Every second, give or take a tenth; the newest landed just now, so it is due in about a second.
        holding(updatesLanded(ENOUGH, 1, nowSeconds(), 0.1));
        await waitForNode(operator, 'progressing');

        expect(await nodesUntil(operator, 'lagging', 5_000)).toEqual(['lagging']);
        operator.stop();
        close();
    }, 10_000);

    test('the newest update outside the node\'s history counts as lagging: no update for hours', async () => {
        const { operator, holding, close } = await setUp();
        const updates = updatesLanded(ENOUGH, 900, nowSeconds(), 30);
        holding([...updates.slice(0, -1), { ...updates[updates.length - 1], blockTime: null }]);

        await waitForNode(operator, 'lagging');
        operator.stop();
        close();
    });

    test('an update landing while lagging takes it back to progressing', async () => {
        const { operator, holding, close } = await setUp();
        const late = updatesLanded(ENOUGH, 60, nowSeconds() - 600, 5);
        holding(late);
        await waitForNode(operator, 'lagging');

        const back = nodesUntil(operator, 'progressing');
        holding([...late.slice(1), { signature: 'update-new', slot: 2_000, blockTime: nowSeconds(), outputSlot: 999n }]);
        expect(await back).toEqual(['progressing']);
        operator.stop();
        close();
    });

    test('Solana\'s RPC becoming unavailable makes it undetermined, naming Solana', async () => {
        const { operator, holding, world, close } = await setUp();
        holding(updatesLanded(2, 60, nowSeconds()));
        await waitForNode(operator, 'progressing');

        world.solanaAnswers = false;
        const undetermined = await waitForNode(operator, 'undetermined', 10_000);
        expect(await firstValueFrom(undetermined.data.unavailableRpcDependencies$)).toEqual(['solana']);
        operator.stop();
        close();
    }, 15_000);
});

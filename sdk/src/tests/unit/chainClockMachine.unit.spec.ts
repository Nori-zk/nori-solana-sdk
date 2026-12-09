import { firstValueFrom, NEVER } from 'rxjs';
import { chainPositionEstimateOf$ } from '../../chains/chainClock.impl.js';
import { createEthereumClockMachine } from '../../chains/ethereumClock.impl.js';
import { createSolanaClockMachine } from '../../chains/solanaClock.impl.js';
import { TransportsNotProvidedError } from '../../rpc/connection/apiMethodTransportSupport.js';
import { solanaChain } from '../../rpc/connection/connections.js';
import {
    createFakeEthereumProvider,
    createFakeSolanaRpc,
    createTestConnections,
    FAST_POLL_INTERVAL_MS,
    FAST_TIMINGS,
    waitForNode,
} from '../testUtils.js';

/** How often the simulated chains move on, in ms: fast, so a clock places them within a test. */
const TICK_MS = 100;

/**
 * Both test chains, each moving on one slot or block every `TICK_MS`, over the test connections.
 *
 * @returns The connections and their switches, each chain's position now, and `stop()`.
 */
async function movingChains() {
    const ethereum = createFakeEthereumProvider([], { latestBlock: 1_000 });
    const solana = await createFakeSolanaRpc([]);
    const test = createTestConnections(ethereum.provider, solana.rpc);
    const ticking = setInterval(() => {
        ethereum.state.latestBlock++;
        ethereum.state.finalizedBlock++;
        solana.state.slot++;
    }, TICK_MS);
    return {
        test,
        ethereumBlock: () => ethereum.state.latestBlock,
        solanaSlot: () => solana.state.slot,
        stop: () => {
            clearInterval(ticking);
            test.close();
        },
    };
}

describe('Solana\'s clock', () => {
    test('samples the finalized slot over http, learns the slot time, and places the chain within its band', async () => {
        const chains = await movingChains();
        const clock = createSolanaClockMachine(chains.test.connections, FAST_TIMINGS);

        await waitForNode(clock, 'tracking', 20_000);
        const estimate = await firstValueFrom(chainPositionEstimateOf$(clock));

        expect(estimate.trusted).toBe(true);
        expect(Math.abs(estimate.position - chains.solanaSlot())).toBeLessThanOrEqual(estimate.bandPositions + 2);
        clock.stop();
        expect(await firstValueFrom(clock.status$)).toBe('stopped');
        chains.stop();
    }, 30_000);

    test('waits for the connection while Solana\'s http is down, keeping its estimate, and comes back once it answers', async () => {
        const chains = await movingChains();
        const clock = createSolanaClockMachine(chains.test.connections, FAST_TIMINGS);
        await waitForNode(clock, 'tracking', 20_000);

        chains.test.world.solanaAnswers = false;
        const waiting = await waitForNode(clock, 'waitingForConnection', 20_000);
        expect(waiting.data.waitingOn).toContain('solana');
        expect(waiting.data.positionsPerMs).toBeDefined();

        chains.test.world.solanaAnswers = true;
        await waitForNode(clock, 'tracking', 20_000);
        clock.stop();
        chains.stop();
    }, 60_000);

    test('refuses to start on a Solana chain with no http: its tip must not come through the websocket it measures', async () => {
        const chains = await movingChains();
        // What a configuration with no Solana http builds; its clock is the one this refuses to start, so it has none yet.
        const withoutHttp = {
            ethereum: chains.test.connections.ethereum,
            solana: Object.assign(solanaChain({}, FAST_POLL_INTERVAL_MS), { clock$: NEVER }),
        };

        expect(() => createSolanaClockMachine(withoutHttp)).toThrow(TransportsNotProvidedError);
        chains.stop();
    });
});

describe('Ethereum\'s clock', () => {
    test('samples the latest block over http, learns the block time, and places the chain within its band', async () => {
        const chains = await movingChains();
        const clock = createEthereumClockMachine(chains.test.connections, FAST_TIMINGS);

        await waitForNode(clock, 'tracking', 20_000);
        const estimate = await firstValueFrom(chainPositionEstimateOf$(clock));

        expect(estimate.trusted).toBe(true);
        expect(Math.abs(estimate.position - chains.ethereumBlock())).toBeLessThanOrEqual(estimate.bandPositions + 2);
        clock.stop();
        expect(await firstValueFrom(clock.status$)).toBe('stopped');
        chains.stop();
    }, 30_000);

    test('waits for the connection while Ethereum\'s http is down, and comes back once it answers', async () => {
        const chains = await movingChains();
        const clock = createEthereumClockMachine(chains.test.connections, FAST_TIMINGS);
        await waitForNode(clock, 'tracking', 20_000);

        chains.test.world.ethereumAnswers = false;
        const waiting = await waitForNode(clock, 'waitingForConnection', 20_000);
        expect(waiting.data.waitingOn).toContain('ethereum');

        chains.test.world.ethereumAnswers = true;
        await waitForNode(clock, 'tracking', 20_000);
        clock.stop();
        chains.stop();
    }, 60_000);
});

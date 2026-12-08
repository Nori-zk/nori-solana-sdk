import { createFinalizedBlockMachine } from '../../bridgeState/finalizedBlock.impl.js';
import {
    createFakeEthereumProvider,
    createFakeSolanaRpc,
    createTestConnections,
    FAST_TIMINGS,
    waitForNode,
    waitForState,
} from '../testUtils.js';

/** Both chains, connected, over an Ethereum node at block 500 with block 450 finalized. */
async function setUp() {
    const ethereum = createFakeEthereumProvider([], { latestBlock: 500, finalizedBlock: 450 });
    const solana = await createFakeSolanaRpc([]);
    const test = createTestConnections(ethereum.provider, solana.rpc);
    await waitForNode(test.ethereumConnection, 'ready');
    return { ...test, ethereum: ethereum.state };
}

describe('Ethereum\'s latest finalized block', () => {
    test('is read with its number and when it was produced', async () => {
        const { connections, close } = await setUp();
        const finalized = createFinalizedBlockMachine(connections, FAST_TIMINGS);

        const current = await waitForNode(finalized, 'current');

        expect(current.data).toEqual(expect.objectContaining({ blockNumber: 450, timestamp: 450 * 12 }));
        finalized.close();
        close();
    });

    test('is read again on each new block, and follows finality as it moves on', async () => {
        const { connections, ethereum, close } = await setUp();
        const finalized = createFinalizedBlockMachine(connections, FAST_TIMINGS);
        await waitForNode(finalized, 'current');

        ethereum.latestBlock = 532;
        ethereum.finalizedBlock = 482;

        await waitForState(finalized, (state) => state.node === 'current' && state.data.blockNumber === 482, 10_000);
        finalized.close();
        close();
    }, 15_000);

    test('waits for Ethereum while it cannot serve the read, then reads', async () => {
        const { connections, ethereumConnection, world, close } = await setUp();
        world.ethereumAnswers = false;
        await waitForNode(ethereumConnection, 'waitingToRetry');
        const finalized = createFinalizedBlockMachine(connections, FAST_TIMINGS);

        const waiting = await waitForNode(finalized, 'waitingForConnectionWhileLoading');
        expect(waiting.data.waitingOn).toEqual(['ethereum']);

        world.ethereumAnswers = true;
        await waitForNode(finalized, 'current', 10_000);
        finalized.close();
        close();
    }, 15_000);
});

import { generateKeyPairSigner } from '@solana/kit';
import { NoriTokenBridge__factory } from '@nori-zk/ethereum-solana-bridge';
import type { EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { getAddress } from 'ethers';
import { codeChallengeOf } from '../../rpc/eth/codeChallenge.js';
import { createLockedTokensMachine } from '../../tokenBridge/lockedTokens.impl.js';
import {
    createFakeEthereumProvider,
    createFakeSolanaRpc,
    createTestConnections,
    statesDuring,
    waitForNode,
} from '../testUtils.js';

/** The Ethereum token bridge the tokens are locked on. */
const TOKEN_BRIDGE = getAddress('0x' + '22'.repeat(20));

const tokenBridge = NoriTokenBridge__factory.createInterface();

/**
 * The fake Ethereum node, also answering the token bridge's `lockedTokens(codeChallenge)` at a block from
 * `lockedAt(codeChallenge, block)`, and recording each call's block.
 *
 * @param lockedAt The locked bridge units for a commitment at a block.
 * @returns The provider, the calls made, and the node's state.
 */
function tokenBridgeNode(lockedAt: (codeChallenge: bigint, block: number) => bigint) {
    const node = createFakeEthereumProvider([], { latestBlock: 500, finalizedBlock: 450 });
    const calls: { to: string; block: number }[] = [];
    const call = async (transaction: { to: string; data: string; blockTag?: number | string }) => {
        const [codeChallenge] = tokenBridge.decodeFunctionData('lockedTokens', transaction.data);
        const block = Number(transaction.blockTag ?? node.state.latestBlock);
        calls.push({ to: getAddress(transaction.to), block });
        return tokenBridge.encodeFunctionResult('lockedTokens', [lockedAt(codeChallenge as bigint, block)]);
    };
    const provider = Object.assign(Object.create(null) as object, node.provider, { call }) as unknown as EthereumProvider;
    Object.assign(provider, { provider });
    return { provider, calls, state: node.state };
}

/** Both chains, connected, over the token bridge node. */
async function setUp(lockedAt: (codeChallenge: bigint, block: number) => bigint) {
    const node = tokenBridgeNode(lockedAt);
    const solana = await createFakeSolanaRpc([]);
    const test = createTestConnections(node.provider, solana.rpc);
    await waitForNode(test.ethereumConnection, 'ready');
    return { ...test, calls: node.calls };
}

describe('a recipient\'s locked tokens on the Ethereum token bridge', () => {
    test('are read for the recipient\'s commitment at the block given, on the token bridge', async () => {
        const recipient = (await generateKeyPairSigner()).address;
        const challenge = codeChallengeOf(recipient);
        const { connections, calls, close } = await setUp((codeChallenge, block) => (codeChallenge === challenge ? BigInt(block) * 10n : 0n));
        const locked = createLockedTokensMachine(connections, TOKEN_BRIDGE, recipient, 420);

        const current = await waitForNode(locked, 'current');

        expect(current.data).toEqual(expect.objectContaining({ recipient, blockNumber: 420, lockedTokens: 4_200n }));
        expect(calls).toEqual([{ to: TOKEN_BRIDGE, block: 420 }]);
        locked.close();
        close();
    });

    test('are read once: a finalized block\'s state never changes', async () => {
        const recipient = (await generateKeyPairSigner()).address;
        const { connections, calls, close } = await setUp(() => 7n);
        const locked = createLockedTokensMachine(connections, TOKEN_BRIDGE, recipient, 420);
        await waitForNode(locked, 'current');

        const states = await statesDuring(locked, 300);

        expect(new Set(states.map(({ node }) => node))).toEqual(new Set(['current']));
        expect(calls).toHaveLength(1);
        locked.close();
        close();
    });

    test('wait for Ethereum while it cannot serve the read, naming it, then read once it can', async () => {
        const recipient = (await generateKeyPairSigner()).address;
        const { connections, ethereumConnection, world, close } = await setUp(() => 7n);
        world.ethereumAnswers = false;
        await waitForNode(ethereumConnection, 'waitingToRetry');
        const locked = createLockedTokensMachine(connections, TOKEN_BRIDGE, recipient, 420);

        const waiting = await waitForNode(locked, 'waitingForConnectionWhileLoading');
        expect(waiting.data.waitingOn).toEqual(['ethereum']);

        world.ethereumAnswers = true;
        const current = await waitForNode(locked, 'current', 10_000);
        expect(current.data.lockedTokens).toBe(7n);
        locked.close();
        close();
    }, 15_000);

    test('a support the configuration cannot serve is refused when the machine is made', async () => {
        const recipient = (await generateKeyPairSigner()).address;
        const { connections, close } = await setUp(() => 7n);
        expect(() => createLockedTokensMachine(connections, TOKEN_BRIDGE, recipient, 420, {}, { only: ['wallet'] })).toThrow();
        close();
    });
});

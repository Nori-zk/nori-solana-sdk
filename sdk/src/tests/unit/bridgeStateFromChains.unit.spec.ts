import { BehaviorSubject, firstValueFrom } from 'rxjs';
import { createBridgeStateMachine, type BridgeStateSources } from '../../bridgeState/bridgeState.impl.js';
import {
    createFakeEthereumProvider,
    createFakeSolanaRpc,
    createTestConnections,
    nodesUntil,
    waitForNode,
} from '../testUtils.js';

/** A beacon chain that starts at time 0, a slot every 12 s: a block at `12 n` s is in slot `n`. */
const NETWORK = { beaconGenesisTime: 0, secondsPerSlot: 12 };

/** A state of a read machine, as the bridge state machine reads its sources. */
type SourceState = { node: string; data: Record<string, unknown> };

/**
 * The two running machines the bridge state is read from, whose states the
 * test sets: the Solana state account (`latest_head`, `queue_cursor`) and
 * Ethereum's finalized block (its number, and its timestamp, whose beacon
 * slot is `timestamp / 12`).
 *
 * @returns The sources, and the switches that move them.
 */
function sources() {
    const account$ = new BehaviorSubject<SourceState>({ node: 'loading', data: { bridgeState: undefined } });
    const block$ = new BehaviorSubject<SourceState>({ node: 'loading', data: { blockNumber: undefined, timestamp: undefined } });
    return {
        sources: { bridgeStateAccount: { state$: account$ }, finalizedBlock: { state$: block$ } } as unknown as BridgeStateSources,
        /** The state account holds `latestHead` and `queueCursor`. */
        head: (latestHead: bigint, queueCursor = 0n) =>
            account$.next({ node: 'current', data: { bridgeState: { latestHead, queueCursor } } }),
        /** Ethereum's finalized block is `blockNumber`, in beacon slot `slot`. */
        finalized: (blockNumber: number, slot: number) =>
            block$.next({ node: 'current', data: { blockNumber, timestamp: slot * 12 } }),
    };
}

/** Both test chains, connected, and the bridge state machine over sources the test moves. */
async function setUp() {
    const ethereum = createFakeEthereumProvider([], { latestBlock: 1_000 });
    const solana = await createFakeSolanaRpc([]);
    const test = createTestConnections(ethereum.provider, solana.rpc);
    await Promise.all([waitForNode(test.ethereumConnection, 'ready'), waitForNode(test.solanaConnection, 'ready')]);
    const moved = sources();
    const bridge = createBridgeStateMachine(test.connections, moved.sources, NETWORK);
    return { ...test, ...moved, bridge };
}

describe('the bridge state, from the chains alone', () => {
    test('is undetermined until both the state account and the finalized block are read, and says so with no RPC unavailable', async () => {
        const { bridge, head, close } = await setUp();
        const undetermined = await waitForNode(bridge, 'undetermined');
        expect(await firstValueFrom(undetermined.data.unavailableRpcDependencies$)).toEqual([]);

        head(100n);
        const stillUndetermined = await firstValueFrom(bridge.state$);
        expect(stillUndetermined.node).toBe('undetermined');
        bridge.stop();
        close();
    });

    test('Ethereum\'s finalized slot not past latest_head: it awaits finality', async () => {
        const { bridge, head, finalized, close } = await setUp();
        head(100n, 7n);
        finalized(5_000, 100);

        const awaiting = await waitForNode(bridge, 'awaitingFinality');
        expect(awaiting.data).toEqual({ latestHead: 100n, queueCursor: 7n });
        bridge.stop();
        close();
    });

    test('Ethereum\'s finalized slot past latest_head: it awaits a proof up to the finalized block', async () => {
        const { bridge, head, finalized, close } = await setUp();
        head(100n, 7n);
        finalized(5_010, 110);

        const awaiting = await waitForNode(bridge, 'awaitingProof');
        expect(awaiting.data).toEqual({ latestHead: 100n, queueCursor: 7n, jobToBlock: 5_010n });
        bridge.stop();
        close();
    });

    test('the loop: finality arrives past latest_head, the proof lands as an update, and it awaits finality again', async () => {
        const { bridge, head, finalized, close } = await setUp();
        head(100n);
        finalized(5_000, 100);
        await waitForNode(bridge, 'awaitingFinality');

        const toProof = nodesUntil(bridge, 'awaitingProof');
        finalized(5_012, 112);
        expect(await toProof).toEqual(['awaitingProof']);

        const landed = nodesUntil(bridge, 'awaitingFinality');
        head(112n, 3n);
        expect(await landed).toEqual(['updateLanded', 'awaitingFinality']);
        bridge.stop();
        close();
    });

    test('an update that lands behind finality goes on awaiting a proof', async () => {
        const { bridge, head, finalized, close } = await setUp();
        head(100n);
        finalized(5_020, 120);
        await waitForNode(bridge, 'awaitingProof');

        const landed = nodesUntil(bridge, 'awaitingProof');
        head(110n);
        expect(await landed).toEqual(['updateLanded', 'awaitingProof']);
        const awaiting = await waitForNode(bridge, 'awaitingProof');
        expect(awaiting.data.jobToBlock).toBe(5_020n);
        bridge.stop();
        close();
    });

    test('an update while no proof was in flight, such as a realignment, lands unexpectedly', async () => {
        const { bridge, head, finalized, close } = await setUp();
        head(100n);
        finalized(5_000, 100);
        await waitForNode(bridge, 'awaitingFinality');

        const landed = nodesUntil(bridge, 'updateLanded');
        head(90n);
        expect(await landed).toEqual(['updateLanded']);
        bridge.stop();
        close();
    });

    test('an RPC dependency becoming unavailable makes it undetermined, naming the dependency, and it decides again once it is back', async () => {
        const { bridge, head, finalized, world, close } = await setUp();
        head(100n);
        finalized(5_000, 100);
        await waitForNode(bridge, 'awaitingFinality');

        world.solanaAnswers = false;
        const undetermined = await waitForNode(bridge, 'undetermined', 10_000);
        expect(await firstValueFrom(undetermined.data.unavailableRpcDependencies$)).toEqual(['solana']);

        world.solanaAnswers = true;
        await waitForNode(bridge, 'awaitingFinality', 10_000);
        bridge.stop();
        close();
    }, 20_000);
});

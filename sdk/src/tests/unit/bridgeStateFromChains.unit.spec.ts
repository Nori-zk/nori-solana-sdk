import { firstValueFrom, map, ReplaySubject, Subject, take } from 'rxjs';
import { createBridgeStateMachine, type BridgeStateSources } from '../../bridgeState/bridgeState.impl.js';
import { FinalizedBlockGraph } from '../../bridgeState/finalizedBlock.js';
import { type NoriSolTokenBridge } from '../../program/accounts/noriSolTokenBridge.js';
import { BridgeStateGraph as BridgeStateAccountGraph } from '../../proofQueue/bridgeState.js';
import { type ChainConnections } from '../../rpc/connection/connections.js';
import { dueOn, startReadThroughConnectionsMachine } from '../../rpc/connection/operations/readThroughConnections.impl.js';
import {
    createFakeEthereumProvider,
    createFakeSolanaRpc,
    createNoriSolTokenBridge,
    createTestConnections,
    nodesUntil,
    waitForNode,
} from '../testUtils.js';

/** A beacon chain that starts at time 0, a slot every 12 s: a block at `12 n` s is in slot `n`. */
const NETWORK = { beaconGenesisTime: 0, secondsPerSlot: 12 };

/**
 * The two running machines the bridge state is read from, whose states the
 * test sets: the Solana state account (`latest_head`, `queue_cursor`) and
 * Ethereum's finalized block (its number, and its timestamp, whose beacon
 * slot is `timestamp / 12`).
 *
 * @returns The sources, and the switches that move them.
 */
function sources(connections: ChainConnections) {
    const bridgeState$ = new ReplaySubject<NoriSolTokenBridge>(1);
    const bridgeStateChanged$ = new Subject<void>();
    const block$ = new ReplaySubject<{ blockNumber: number; timestamp: number }>(1);
    const blockChanged$ = new Subject<void>();
    const sources: BridgeStateSources = {
        bridgeStateAccount: startReadThroughConnectionsMachine(BridgeStateAccountGraph, {
            connections,
            read: () => bridgeState$.pipe(take(1), map((bridgeState) => ({ bridgeState }))),
            refreshOn: () => dueOn(bridgeStateChanged$),
            needs: ['solana'],
        }),
        finalizedBlock: startReadThroughConnectionsMachine(FinalizedBlockGraph, {
            connections,
            read: () => block$.pipe(take(1)),
            refreshOn: () => dueOn(blockChanged$),
            needs: ['ethereum'],
        }),
    };
    return {
        sources,
        /** The state account holds `latestHead` and `queueCursor`. */
        head: (latestHead: bigint, queueCursor = 0n) => {
            bridgeState$.next(createNoriSolTokenBridge(latestHead, queueCursor, 0n));
            bridgeStateChanged$.next();
        },
        /** Ethereum's finalized block is `blockNumber`, in beacon slot `slot`. */
        finalized: (blockNumber: number, slot: number) => {
            block$.next({ blockNumber, timestamp: slot * 12 });
            blockChanged$.next();
        },
        /** Stops both source machines. */
        stopSources: () => {
            sources.bridgeStateAccount.stop();
            sources.finalizedBlock.stop();
        },
    };
}

/** Both test chains, connected, and the bridge state machine over sources the test moves. */
async function setUp() {
    const ethereum = createFakeEthereumProvider([], { latestBlock: 1_000 });
    const solana = await createFakeSolanaRpc([]);
    const test = createTestConnections(ethereum.provider, solana.rpc);
    await Promise.all([waitForNode(test.ethereumConnection, 'ready'), waitForNode(test.solanaConnection, 'ready')]);
    const moved = sources(test.connections);
    const bridge = createBridgeStateMachine(test.connections, moved.sources, NETWORK);
    return {
        ...test,
        ...moved,
        bridge,
        /** Stops the source machines, then the test connections. */
        close: () => {
            moved.stopSources();
            test.close();
        },
    };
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

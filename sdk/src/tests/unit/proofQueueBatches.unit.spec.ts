import { type RunningMachineSet } from '@yaw-rx/ystate';
import { isNode } from '@yaw-rx/ystate/selectors';
import { filter, firstValueFrom, map, throwError, timeout } from 'rxjs';
import { createBridgeStateMachine } from '../../proofQueue/bridgeState.impl.js';
import { createCommittedProofQueueBatchesMachine } from '../../proofQueue/committedProofQueueBatches.impl.js';
import { type CommittedProofQueueBatchesState } from '../../proofQueue/committedProofQueueBatches.js';
import { createEthereumBlocksMachine } from '../../proofQueue/ethereumBlocks.impl.js';
import { createProofQueueBatchesMachine } from '../../proofQueue/proofQueueBatches.impl.js';
import { createProofQueueBatchRequestsMachine } from '../../proofQueue/proofQueueBatchRequests.impl.js';
import { type ProofQueueBatchesView } from '../../proofQueue/proofQueueBatches.js';
import { createProofQueueWaitingMachine } from '../../proofQueue/proofQueueWaiting.impl.js';
import { type ProofQueueWaiting } from '../../proofQueue/proofQueueWaiting.js';
import {
    createContiguousBatches,
    createFakeEthereumProvider,
    createFakeSolanaRpc,
    createTestConnections,
    FAST_TIMINGS,
    QUEUE_ADDRESS,
    statesDuring,
    waitForNode,
    TARGET_A,
    TARGET_B,
    type FakeProofRequest,
} from '../testUtils.js';

const addresses = { proofQueueAddress: QUEUE_ADDRESS };

/** 40 requests three blocks apart from block 100; target A enqueued the even ids. */
function createRequests(): FakeProofRequest[] {
    return Array.from({ length: 40 }, (_, id) => ({
        requestId: BigInt(id),
        blockNumber: 100 + id * 3,
        target: id % 2 === 0 ? TARGET_A : TARGET_B,
    }));
}

/** Batches of four requests up to `queueCursor`. */
const batchesUpTo = (queueCursor: number) =>
    createContiguousBatches(Array.from({ length: queueCursor / 4 }, () => 4));

/** Batch `k` holds requests `4k`–`4k+3`; its proof read the queue at the last one's block. */
const outputBlockOf = (index: number) => 109 + 12 * index;

/**
 * The fake chains, their connections and the machines the batches view
 * reads from; `close()` closes them all.
 *
 * @param queueCursor How many requests the committed batches cover.
 * @param requests The requests the queue enqueued (default: `createRequests()`).
 */
async function setUp(queueCursor: number, requests: FakeProofRequest[] = createRequests()) {
    const ethereum = createFakeEthereumProvider(requests, { latestBlock: 400, finalizedBlock: 350 });
    const solana = await createFakeSolanaRpc(batchesUpTo(queueCursor), { outputBlockOf });
    const test = createTestConnections(ethereum.provider, solana.rpc);
    await Promise.all([
        waitForNode(test.connections.ethereum.http.connection, 'ready'),
        waitForNode(test.connections.solana.http.connection, 'ready'),
    ]);
    const startSources = () => ({
        bridgeState: createBridgeStateMachine(test.connections, undefined, FAST_TIMINGS),
        ethereumBlocks: createEthereumBlocksMachine(test.connections, FAST_TIMINGS),
    });
    return { ethereum, solana, ...test, startSources };
}

/**
 * Stops the view and its sources, and closes the connections.
 *
 * @param machines The running machines, each with `stop()`.
 * @param closeConnections Closes the connections.
 */
const stopAll = (machines: RunningMachineSet[], closeConnections: () => void) => {
    for (const machine of machines) machine.stop();
    closeConnections();
};

const ids = (requests: { requestId: bigint }[]) => requests.map(({ requestId }) => requestId.toString()).join(',');

/** A view as `batches:<index[matching]>…`. */
const describeView = ({ batches }: ProofQueueBatchesView) =>
    'batches:' +
    batches
        .map(
            ({ proofQueueBatchIndex, matching }) =>
                proofQueueBatchIndex.toString() + (matching ? `[${matching.map(String).join(',')}]` : '')
        )
        .join(',');

/** The waiting requests as `waiting:<ids>|finalized:<block>`. */
const describeWaiting = ({ requests, finalizedBlock }: ProofQueueWaiting) => `waiting:${ids(requests)}|finalized:${finalizedBlock}`;

/**
 * Waits for the machine to hold `view` in `current`.
 *
 * @param machine The running batches machine.
 * @param view The view, as `describeView` writes it.
 * @returns Once the machine is `current` with that view.
 */
const currentWith = (machine: ReturnType<typeof createProofQueueBatchesMachine>, view: string, timeoutMs = 10_000) =>
    firstValueFrom(
        machine.state$.pipe(
            filter(isNode('current')),
            map(({ data }) => describeView(data.view)),
            filter((described) => described === view),
            timeout({
                first: timeoutMs,
                with: () => throwError(() => new Error(`Was not current with ${view} within ${timeoutMs}ms.`)),
            })
        )
    );

/**
 * Waits for the waiting machine to hold `waiting` in `current`.
 *
 * @param machine The running waiting machine.
 * @param waiting The waiting requests, as `describeWaiting` writes them.
 * @returns Once the machine is `current` with them.
 */
const waitingWith = (machine: ReturnType<typeof createProofQueueWaitingMachine>, waiting: string, timeoutMs = 10_000) =>
    firstValueFrom(
        machine.state$.pipe(
            filter(isNode('current')),
            map(({ data }) => describeWaiting(data.waiting)),
            filter((described) => described === waiting),
            timeout({
                first: timeoutMs,
                with: () => throwError(() => new Error(`Was not current with ${waiting} within ${timeoutMs}ms.`)),
            })
        )
    );

describe('proof queue batches machine', () => {
    test('shows the newest batches and the waiting requests, and follows a commit on Solana', async () => {
        const { solana, connections, close, startSources } = await setUp(32);
        const sources = startSources();
        const proofQueueBatches = createProofQueueBatchesMachine(
            connections,
            addresses,
            { fromBlock: 0, count: 3 },
            sources,
            undefined,
            FAST_TIMINGS
        );
        await currentWith(proofQueueBatches, 'batches:7,6,5');
        const reads = solana.state.multipleAccountsCalls;

        // The commit's program transaction moves the bridge state machine, which refreshes the view.
        await solana.setBatches(batchesUpTo(40));
        await currentWith(proofQueueBatches, 'batches:9,8,7');
        // Batch 7 was held: only the new batches 8 and 9 are read, with the one before each (7 and 8), in one call.
        expect(solana.state.multipleAccountsCalls - reads).toBeLessThanOrEqual(2);
        stopAll([proofQueueBatches, sources.bridgeState, sources.ethereumBlocks], close);
    });

    test('with a target, shows only the batches holding its requests', async () => {
        const { connections, close, startSources } = await setUp(36);
        const sources = startSources();
        const proofQueueBatches = createProofQueueBatchesMachine(
            connections,
            addresses,
            { target: TARGET_A, fromBlock: 0, count: 2 },
            sources,
            undefined,
            FAST_TIMINGS
        );
        await currentWith(proofQueueBatches, 'batches:8[34,32],7[30,28]');
        stopAll([proofQueueBatches, sources.bridgeState, sources.ethereumBlocks], close);
    });

    test('waits for Solana before its first view, then reads it', async () => {
        const { world, connections, close, startSources } = await setUp(32);
        world.solanaAnswers = false;
        await waitForNode(connections.solana.http.connection, 'waitingToRetry');
        const sources = startSources();
        const proofQueueBatches = createProofQueueBatchesMachine(
            connections,
            addresses,
            { fromBlock: 0, count: 1 },
            sources,
            undefined,
            FAST_TIMINGS
        );
        const waiting = await waitForNode(proofQueueBatches, 'waitingForConnectionWhileLoading');
        expect(waiting.data.waitingOn).toEqual(['solana']);

        world.solanaAnswers = true;
        await currentWith(proofQueueBatches, 'batches:7');
        stopAll([proofQueueBatches, sources.bridgeState, sources.ethereumBlocks], close);
    });

    test('fails while the bridge state fails, then reads once it recovers', async () => {
        const { solana, connections, close, startSources } = await setUp(32);
        solana.state.failNextAccountReads = 1;
        const sources = startSources();
        const proofQueueBatches = createProofQueueBatchesMachine(
            connections,
            addresses,
            { fromBlock: 0, count: 1 },
            sources,
            undefined,
            FAST_TIMINGS
        );
        await waitForNode(proofQueueBatches, 'failedWhileLoading');
        await currentWith(proofQueueBatches, 'batches:7');
        stopAll([proofQueueBatches, sources.bridgeState, sources.ethereumBlocks], close);
    });

    test('every address\'s view reads through Solana alone: Ethereum failing never fails it', async () => {
        const { world, connections, close, startSources } = await setUp(32);
        world.ethereumAnswers = false;
        await waitForNode(connections.ethereum.http.connection, 'waitingToRetry');
        const sources = startSources();
        const proofQueueBatches = createProofQueueBatchesMachine(connections, addresses, { fromBlock: 0, count: 2 }, sources, undefined, FAST_TIMINGS);

        await currentWith(proofQueueBatches, 'batches:7,6');
        stopAll([proofQueueBatches, sources.bridgeState, sources.ethereumBlocks], close);
    });
});

describe('proof queue waiting machine', () => {
    test('reads the requests no batch covers yet back from the latest block, only as far as they go, and never the deploy block', async () => {
        const { ethereum, connections, close, startSources } = await setUp(32);
        const sources = startSources();
        const waiting = createProofQueueWaitingMachine(
            connections,
            addresses,
            { fromBlock: 0, maxBlockRangePerQuery: 10 },
            sources,
            undefined,
            FAST_TIMINGS
        );

        await waitingWith(waiting, 'waiting:32,33,34,35,36,37,38,39|finalized:350');
        // Requests 32-39 are at blocks 196-217, after the newest batch's output block (193): the read went back from
        // block 400 ten blocks at a time and never below block 194, nor to the deploy block.
        expect(Math.min(...ethereum.state.logQueries.map(([from]) => from))).toBe(194);
        expect(ethereum.state.logQueries[0]).toEqual([391, 400]);
        stopAll([waiting, sources.bridgeState, sources.ethereumBlocks], close);
    });

    test('with the queue head at the queue cursor, nothing waits, and no log is read', async () => {
        const { ethereum, connections, close, startSources } = await setUp(40);
        const sources = startSources();
        const waiting = createProofQueueWaitingMachine(connections, addresses, { fromBlock: 0 }, sources, undefined, FAST_TIMINGS);

        await waitingWith(waiting, 'waiting:|finalized:350');
        const current = await waitForNode(waiting, 'current');
        expect(current.data.waiting).toEqual(expect.objectContaining({ head: 40n, queueCursor: 40n }));
        expect(ethereum.state.logQueries).toEqual([]);
        stopAll([waiting, sources.bridgeState, sources.ethereumBlocks], close);
    });

    test('on a new block reads only the blocks after the last one read, and drops what a commit covers', async () => {
        const requests = [...createRequests(), { requestId: 40n, blockNumber: 405, target: TARGET_A }];
        const { ethereum, solana, connections, close, startSources } = await setUp(32, requests);
        const sources = startSources();
        const waiting = createProofQueueWaitingMachine(connections, addresses, { fromBlock: 0 }, sources, undefined, FAST_TIMINGS);
        await waitingWith(waiting, 'waiting:32,33,34,35,36,37,38,39|finalized:350');

        ethereum.state.logQueries = [];
        ethereum.state.latestBlock = 410;
        await waitingWith(waiting, 'waiting:32,33,34,35,36,37,38,39,40|finalized:350');
        expect(ethereum.state.logQueries.every(([from]) => from > 400)).toBe(true);

        await solana.setBatches(batchesUpTo(40));
        await waitingWith(waiting, 'waiting:40|finalized:350');
        stopAll([waiting, sources.bridgeState, sources.ethereumBlocks], close);
    });

    test('with a target, keeps only its own waiting requests', async () => {
        const { connections, close, startSources } = await setUp(32);
        const sources = startSources();
        const waiting = createProofQueueWaitingMachine(connections, addresses, { target: TARGET_A, fromBlock: 0 }, sources, undefined, FAST_TIMINGS);

        await waitingWith(waiting, 'waiting:32,34,36,38|finalized:350');
        stopAll([waiting, sources.bridgeState, sources.ethereumBlocks], close);
    });

    test('waiting requests the logs do not hold fail the read, saying which, instead of reading further back', async () => {
        // Request 32's log is below the newest batch's output block, where no request no batch covers can be.
        const requests = createRequests().map((request) => (request.requestId === 32n ? { ...request, blockNumber: 150 } : request));
        const { connections, close, startSources } = await setUp(32, requests);
        const sources = startSources();
        const waiting = createProofQueueWaitingMachine(connections, addresses, { fromBlock: 0 }, sources, undefined, FAST_TIMINGS);

        const failed = await waitForNode(waiting, 'failedWhileLoading');
        expect(failed.data.error).toEqual(expect.stringContaining('do not hold every request from 32 to 39'));
        stopAll([waiting, sources.bridgeState, sources.ethereumBlocks], close);
    });

    test('Ethereum failing fails the waiting requests alone: the batches view stays current', async () => {
        const { world, connections, close, startSources } = await setUp(32);
        const sources = startSources();
        const proofQueueBatches = createProofQueueBatchesMachine(connections, addresses, { fromBlock: 0, count: 1 }, sources, undefined, FAST_TIMINGS);
        const waiting = createProofQueueWaitingMachine(connections, addresses, { fromBlock: 0 }, sources, undefined, FAST_TIMINGS);
        await currentWith(proofQueueBatches, 'batches:7');
        await waitingWith(waiting, 'waiting:32,33,34,35,36,37,38,39|finalized:350');

        world.ethereumAnswers = false;
        await waitForNode(connections.ethereum.http.connection, 'waitingToRetry');
        const batchesMeanwhile = await statesDuring(proofQueueBatches, 300);
        expect(new Set(batchesMeanwhile.map(({ node }) => node))).toEqual(new Set(['current']));
        stopAll([proofQueueBatches, waiting, sources.bridgeState, sources.ethereumBlocks], close);
    });
});

describe('committed proof queue batches machine', () => {
    /** The indices a `current` state holds, joined. */
    const committedOf = (state: CommittedProofQueueBatchesState) =>
        state.node === 'current' ? state.data.committed.map(({ proofQueueBatchIndex }) => proofQueueBatchIndex).join(',') : undefined;

    test('reads the batches from the index given, then each batch the bridge commits after them, once', async () => {
        const { solana, connections, close } = await setUp(16);
        const committed = createCommittedProofQueueBatchesMachine(connections, 2n, undefined, FAST_TIMINGS);
        const first = await waitForNode(committed, 'current');
        expect(committedOf(first)).toBe('2,3');
        expect(first.data.committed[0]).toEqual(
            expect.objectContaining({
                inputQueueCursor: 8n,
                outputQueueCursor: 12n,
                outputBlockNumber: BigInt(outputBlockOf(2)),
                previousOutputBlockNumber: BigInt(outputBlockOf(1)),
            })
        );

        await solana.setBatches(batchesUpTo(24));
        await firstValueFrom(committed.state$.pipe(filter((state) => committedOf(state) === '4,5'), timeout(10_000)));
        committed.stop();
        close();
    });
});

describe('proof queue batch requests machine', () => {
    /** Batch 2: requests 8–11, enqueued after batch 1's output block. */
    const batch = {
        proofQueueBatchIndex: 2n,
        proofQueueBatchAddress: 'Batch11111111111111111111111111111111111111',
        root: '0x' + '02'.repeat(32),
        inputQueueCursor: 8n,
        outputQueueCursor: 12n,
        outputBlockNumber: BigInt(outputBlockOf(2)),
        previousOutputBlockNumber: BigInt(outputBlockOf(1)),
    };
    const loadedIds = async (machine: ReturnType<typeof createProofQueueBatchRequestsMachine>) =>
        ids((await waitForNode(machine, 'current')).data.requests);

    test("reads the batch's requests, or only a target's", async () => {
        const { connections, close } = await setUp(40);
        const all = createProofQueueBatchRequestsMachine(connections, QUEUE_ADDRESS, batch, { fromBlock: 0 });
        expect(await loadedIds(all)).toBe('8,9,10,11');
        const targets = createProofQueueBatchRequestsMachine(connections, QUEUE_ADDRESS, batch, {
            target: TARGET_A,
            fromBlock: 0,
        });
        expect(await loadedIds(targets)).toBe('8,10');
        all.stop();
        targets.stop();
        close();
    });

    test('reads through Ethereum alone, waiting for it and not for Solana', async () => {
        const { world, connections, close } = await setUp(40);
        world.solanaAnswers = false;
        world.ethereumAnswers = false;
        await Promise.all([
            waitForNode(connections.solana.http.connection, 'waitingToRetry'),
            waitForNode(connections.ethereum.http.connection, 'waitingToRetry'),
        ]);
        const proofQueueBatchRequests = createProofQueueBatchRequestsMachine(
            connections,
            QUEUE_ADDRESS,
            batch,
            { fromBlock: 0 },
            FAST_TIMINGS
        );
        const waiting = await waitForNode(proofQueueBatchRequests, 'waitingForConnectionWhileLoading');
        expect((waiting.data as { waitingOn: string[] }).waitingOn).toEqual(['ethereum']);

        world.ethereumAnswers = true;
        expect(await loadedIds(proofQueueBatchRequests)).toBe('8,9,10,11');
        proofQueueBatchRequests.stop();
        close();
    });
});

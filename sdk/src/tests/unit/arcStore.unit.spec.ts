import { firstValueFrom, lastValueFrom, take, toArray } from 'rxjs';
import { type ProofRequest } from '../../rpc/eth/proofRequest.js';
import { type ProofQueueBatchSummary } from '../../rpc/solana/proofQueueBatchSummaries.js';
import { createArcStore } from '../../utils/arcStore.js';

const requestSchema = {
    identityOf: (request: ProofRequest) => ({ requestId: request.requestId, transactionHash: request.transactionHash }),
    keyOf: ({ requestId, transactionHash }: { requestId: bigint; transactionHash: string }) => `${requestId}:${transactionHash}`,
    queries: {
        requestId: (request: ProofRequest) => request.requestId,
        target: (request: ProofRequest) => request.target,
        transactionHash: (request: ProofRequest) => request.transactionHash,
    },
};

const batchSchema = {
    identityOf: (batch: ProofQueueBatchSummary) => batch.proofQueueBatchIndex,
    keyOf: (index: bigint) => index.toString(),
    queries: { index: (batch: ProofQueueBatchSummary) => batch.proofQueueBatchIndex },
};

const TARGET_A = '0x000000000000000000000000000000000000000a';
const TARGET_B = '0x000000000000000000000000000000000000000b';

/**
 * A proof request as its `ProofRequested` log records it.
 *
 * @param requestId The request's id.
 * @param transactionHash The transaction that enqueued it.
 * @param target The address that enqueued it.
 * @returns The request.
 */
const requestOf = (requestId: bigint, transactionHash: string, target = TARGET_A): ProofRequest => ({
    requestId,
    target,
    slotKey: '0x01',
    blockNumber: 100,
    transactionHash,
});

/**
 * A committed batch covering the ids from `inputQueueCursor` up to `outputQueueCursor`.
 *
 * @param proofQueueBatchIndex The batch's index.
 * @param inputQueueCursor The first id it holds.
 * @param outputQueueCursor One past the last id it holds.
 * @returns The batch summary.
 */
const batchOf = (proofQueueBatchIndex: bigint, inputQueueCursor: bigint, outputQueueCursor: bigint): ProofQueueBatchSummary => ({
    proofQueueBatchIndex,
    proofQueueBatchAddress: `batch${proofQueueBatchIndex}`,
    root: '0x00',
    inputQueueCursor,
    outputQueueCursor,
    outputBlockNumber: 200n,
    previousOutputBlockNumber: -1n,
});

describe('ARC store', () => {
    test('a value nothing holds is not kept', async () => {
        const requests = createArcStore(requestSchema);
        requests.put([requestOf(1n, '0xa1')]);

        expect(await firstValueFrom(requests.select('requestId', 1n))).toEqual([]);
        requests.end();
    });

    test('a select holds the entries put while it is subscribed', async () => {
        const requests = createArcStore(requestSchema);
        const request = requestOf(1n, '0xa1');
        const sets = firstValueFrom(requests.select('requestId', 1n).pipe(take(2), toArray()));
        requests.put([request]);

        expect(await sets).toEqual([[], [request]]);
        requests.end();
    });

    test('a held query value keeps new matching values and leaves the others out', async () => {
        const requests = createArcStore(requestSchema);
        const first = requestOf(1n, '0xa1', TARGET_A);
        const other = requestOf(2n, '0xb2', TARGET_B);
        const second = requestOf(3n, '0xa3', TARGET_A);
        const sets = firstValueFrom(requests.select('target', TARGET_A).pipe(take(3), toArray()));
        requests.put([first]);
        requests.put([other]);
        requests.put([second]);

        expect(await sets).toEqual([[], [first], [first, second]]);
        expect(await firstValueFrom(requests.select('target', TARGET_B))).toEqual([]);
        requests.end();
    });

    test('a reorg shows as two identities at one id, then the new one once the old is dropped', async () => {
        const requests = createArcStore(requestSchema);
        const before = requestOf(5n, '0xbefore');
        const after = requestOf(5n, '0xafter');
        const sets = firstValueFrom(requests.select('requestId', 5n).pipe(take(4), toArray()));
        requests.put([before]);
        requests.put([after]);
        requests.drop(requestSchema.identityOf(before));

        expect(await sets).toEqual([[], [before], [before, after], [after]]);
        requests.end();
    });

    test('a watch emits the value once it is put, and replays it to a later watch while held', async () => {
        const requests = createArcStore(requestSchema);
        const request = requestOf(1n, '0xa1');
        const identity = requestSchema.identityOf(request);
        const watched = firstValueFrom(requests.watch(identity));
        const held = requests.watch(identity).subscribe();
        requests.put([request]);

        expect(await watched).toBe(request);
        expect(await firstValueFrom(requests.watch(identity))).toBe(request);
        held.unsubscribe();
        requests.end();
    });

    test('an entry is released when its last holder leaves', async () => {
        const requests = createArcStore(requestSchema);
        const request = requestOf(1n, '0xa1');
        const byWatch = requests.watch(requestSchema.identityOf(request)).subscribe();
        const bySelect = requests.select('requestId', 1n).subscribe();
        requests.put([request]);

        byWatch.unsubscribe();
        expect(await firstValueFrom(requests.select('transactionHash', '0xa1'))).toEqual([request]);
        bySelect.unsubscribe();
        expect(await firstValueFrom(requests.select('transactionHash', '0xa1'))).toEqual([]);
        requests.end();
    });

    test('a drop completes the watch and emits once on dropped', async () => {
        const requests = createArcStore(requestSchema);
        const request = requestOf(1n, '0xa1');
        const identity = requestSchema.identityOf(request);
        const watched = lastValueFrom(requests.watch(identity).pipe(toArray()));
        const dropped = lastValueFrom(requests.dropped(identity).pipe(toArray()));
        requests.put([request]);
        requests.drop(identity);

        expect(await watched).toEqual([request]);
        expect(await dropped).toEqual([undefined]);
        expect(await firstValueFrom(requests.select('requestId', 1n))).toEqual([]);
        requests.end();
    });

    test('putting an identity already held changes nothing', async () => {
        const requests = createArcStore(requestSchema);
        const request = requestOf(1n, '0xa1');
        const sets = lastValueFrom(requests.select('requestId', 1n).pipe(toArray()));
        requests.put([request]);
        requests.put([requestOf(1n, '0xa1')]);
        requests.end();

        expect(await sets).toEqual([[], [request]]);
    });

    test('end completes every stream still subscribed', async () => {
        const requests = createArcStore(requestSchema);
        const identity = { requestId: 1n, transactionHash: '0xa1' };
        const watched = lastValueFrom(requests.watch(identity).pipe(toArray()));
        const selected = lastValueFrom(requests.select('requestId', 1n).pipe(toArray()));
        const dropped = lastValueFrom(requests.dropped(identity).pipe(toArray()));
        requests.end();

        expect(await watched).toEqual([]);
        expect(await selected).toEqual([[]]);
        expect(await dropped).toEqual([]);
    });

    test('a batches store shares one batch between its holders by index', async () => {
        const batches = createArcStore(batchSchema);
        const batch = batchOf(0n, 0n, 4n);
        const watched = firstValueFrom(batches.watch(0n));
        const sets = firstValueFrom(batches.select('index', 0n).pipe(take(2), toArray()));
        batches.put([batch]);

        expect(await watched).toBe(batch);
        expect(await sets).toEqual([[], [batch]]);
        batches.end();
    });
});

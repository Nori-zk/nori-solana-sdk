import { catchError, concat, EMPTY, expand, last, map, merge, type Observable, of, switchMap } from 'rxjs';
import { type ConnectedReadClients } from '../proofRequest/connectedRead.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import { type ProofRequestHistoryAddresses } from '../proofRequest/fetchProofRequestHistory.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import {
    proofRequestsByTarget$,
    type ProofRequestHistoryCursor,
} from '../rpc/eth/proofRequestsByTarget.js';
import { proofQueueBatchSummaries$ } from '../rpc/solana/proofQueueBatchSummaries.js';
import { proofQueueBatchesCovering$ } from '../rpc/solana/proofQueueBatchCovering.js';
import {
    readMachineChanged$,
    readMachineValue$,
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { type createBridgeStateMachine } from './bridgeState.impl.js';
import { type createEthereumBlocksMachine } from './ethereumBlocks.impl.js';
import {
    EMPTY_PROOF_QUEUE_BATCHES_VIEW,
    ProofQueueBatchesGraph,
    type ProofQueueBatchesView,
    type ShownProofQueueBatch,
} from './proofQueueBatches.js';

/** Which proof requests a view of the queue shows, and how far back their logs are read. */
export interface ProofQueueRequestsQuery {
    /** Only this submitting address's requests; every address when omitted. */
    target?: string;
    /** The lowest block to read proof requests from, e.g. the queue's deployment block. */
    fromBlock: number;
    /** Max blocks per log query, kept under the provider's limits. */
    maxBlockRangePerQuery?: number;
}

export interface ProofQueueBatchesQuery extends ProofQueueRequestsQuery {
    /** How many batches to keep in view. */
    count: number;
}

/** The running machines the views of the queue read from. */
export interface ProofQueueBatchesSources {
    /** The bridge's state, from `createBridgeStateMachine`. */
    bridgeState: ReturnType<typeof createBridgeStateMachine>;
    /** Ethereum's latest and finalized blocks, from `createEthereumBlocksMachine`. */
    ethereumBlocks: ReturnType<typeof createEthereumBlocksMachine>;
}

/**
 * The bridge's queue cursor and batch count, from its machine once it is
 * `current`.
 *
 * @param bridgeState The bridge state machine.
 * @returns Them, once; errors with the machine's error when it fails.
 */
export const bridgeStateHeld$ = (bridgeState: ProofQueueBatchesSources['bridgeState']) =>
    readMachineValue$(bridgeState).pipe(
        map(({ bridgeState: held }) => {
            if (held === undefined) throw new Error('The bridge state machine holds no bridge state.');
            return { queueCursor: held.queueCursor, batchCount: held.proofQueueBatchCount };
        })
    );

/** Requests read per page while finding the batches holding an address's requests. */
const TARGET_PAGE_SIZE = 100;

/**
 * The indices of the newest batches, newest first.
 *
 * @param batchCount How many batches the bridge holds.
 * @param count How many to keep.
 * @returns Up to `count` indices.
 */
const newestIndices = (batchCount: bigint, count: number): bigint[] =>
    Array.from(
        { length: Number(batchCount < BigInt(count) ? batchCount : BigInt(count)) },
        (_, i) => batchCount - 1n - BigInt(i)
    );

/**
 * Starts a live view of the bridge's newest `count` proof queue batches, for
 * every submitting address or the batches holding `query.target`'s newest
 * proven requests. The bridge's state comes from its machine: the view
 * reads once it is `current`, fails when it fails, and refreshes when it
 * moves past the view (a new batch or queue cursor), waits for a connection
 * or fails, and on every `recheckTrigger$` emission. Every address's view
 * reads through Solana alone, so Ethereum failing never fails it; a
 * target's reads its requests from Ethereum too, up to the latest block the
 * Ethereum blocks machine holds. A committed batch never changes, so a
 * refresh reads only the batches it does not hold yet. The requests no
 * batch covers yet are `createProofQueueWaitingMachine`'s.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param addresses The queue and program addresses.
 * @param query The submitting address, lowest block and view size.
 * @param sources The bridge state and Ethereum blocks machines the view reads from.
 * @param recheckTrigger$ An extra refresh signal, e.g. Nori's stage changing on its websocket.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads may go through, and which first (default: any transport in
 *   the configurer's order). A target's view reads logs over many block ranges, heavy for whichever transport carries
 *   them, so an app reading through a user's wallet may keep it off the wallet with `{ only: ['http', 'websocket'] }`.
 *   Its sources' machines keep their own.
 * @returns The running machine; its states carry the view. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `stop()`: stops the machine.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export function createProofQueueBatchesMachine(
    connections: ChainConnections,
    addresses: ProofRequestHistoryAddresses,
    query: ProofQueueBatchesQuery,
    sources: ProofQueueBatchesSources,
    recheckTrigger$: Observable<unknown> = EMPTY,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) {
    /**
     * The batches holding `query.target`'s newest proven requests, newest
     * first, each with its request ids: its requests read from Ethereum
     * newest first, a page at a time, until `count` batches are found or
     * none are left.
     *
     * @param clients The clients to read through.
     * @param target The submitting address.
     * @param queueCursor The first request id no batch covers yet.
     * @param batchCount How many batches the bridge holds.
     * @param latestBlock The highest block to read requests from.
     * @returns Each batch's index and the address's request ids in it.
     */
    const readTargetBatches$ = (
        clients: ConnectedReadClients,
        target: string,
        queueCursor: bigint,
        batchCount: bigint,
        latestBlock: number
    ): Observable<Map<bigint, bigint[]>> => {
        /** One page after `after`, its proven requests added to the batches found so far. */
        const page$ = (byBatch: Map<bigint, bigint[]>, after: ProofRequestHistoryCursor | undefined) =>
            clients
                .ethereum((provider) =>
                    proofRequestsByTarget$(provider, addresses.proofQueueAddress, {
                        target,
                        fromBlock: query.fromBlock,
                        toBlock: latestBlock,
                        order: 'desc',
                        pageSize: TARGET_PAGE_SIZE,
                        after,
                        maxBlockRangePerQuery: query.maxBlockRangePerQuery,
                    })
                )
                .pipe(
                    switchMap((page) => {
                        const proven = page.requests
                            .map(({ requestId }) => requestId)
                            .filter((requestId) => requestId < queueCursor);
                        return clients
                            .solana((rpc) =>
                                proofQueueBatchesCovering$(rpc, proven, batchCount, addresses.programAddress)
                            )
                            .pipe(
                                map((found) => {
                                    const next = new Map(byBatch);
                                    for (const requestId of proven) {
                                        const index = found.get(requestId)?.proofQueueBatchIndex;
                                        if (index === undefined) continue;
                                        const ids = next.get(index);
                                        if (ids) next.set(index, [...ids, requestId]);
                                        else if (next.size < query.count) next.set(index, [requestId]);
                                    }
                                    return { byBatch: next, page };
                                })
                            );
                    })
                );
        return page$(new Map(), undefined).pipe(
            expand(({ byBatch, page }) =>
                byBatch.size >= query.count || page.done ? EMPTY : page$(byBatch, page.cursor)
            ),
            last(),
            map(({ byBatch }) => byBatch)
        );
    };

    /**
     * Reads the view: from the bridge's state its machine holds, the newest
     * batches (all of them, or those holding `query.target`'s requests, read
     * up to the latest block the Ethereum blocks machine holds).
     *
     * @param clients The clients to read through.
     * @param target The submitting address the view is filtered on, if any.
     * @param previous The view already held, whose batches are not read again.
     * @returns The view, once.
     */
    const readView$ = (
        clients: ConnectedReadClients,
        target: string | undefined,
        previous: ProofQueueBatchesView
    ): Observable<ProofQueueBatchesView> =>
        bridgeStateHeld$(sources.bridgeState).pipe(
            switchMap(({ queueCursor, batchCount }) =>
                (target === undefined
                    ? of(undefined)
                    : readMachineValue$(sources.ethereumBlocks).pipe(
                          switchMap(({ latestBlock }) => readTargetBatches$(clients, target, queueCursor, batchCount, latestBlock))
                      )
                ).pipe(
                    switchMap((matching) => {
                        const indices = matching
                            ? [...matching.keys()].sort((a, b) => (a < b ? 1 : -1))
                            : newestIndices(batchCount, query.count);
                        // A committed batch never changes: only the batches not held yet are read.
                        const held = new Map(previous.batches.map((batch) => [batch.proofQueueBatchIndex, batch]));
                        return clients
                            .solana((rpc) =>
                                proofQueueBatchSummaries$(
                                    rpc,
                                    indices.filter((index) => !held.has(index)),
                                    addresses.programAddress
                                )
                            )
                            .pipe(
                                map((summaries) => {
                                    const byIndex = new Map([
                                        ...held,
                                        ...summaries.map((summary) => [summary.proofQueueBatchIndex, summary] as const),
                                    ]);
                                    const batches = indices.flatMap((index): ShownProofQueueBatch[] => {
                                        const summary = byIndex.get(index);
                                        return summary ? [{ ...summary, matching: matching?.get(index) }] : [];
                                    });
                                    return { batchCount, queueCursor, batches };
                                })
                            );
                    })
                )
            )
        );

    return startReadThroughConnectionsMachine(ProofQueueBatchesGraph, {
        connections,
        read: (clients, { target, view }) => readView$(clients, target, view).pipe(map((read) => ({ target, view: read }))),
        // Following once the bridge state holds a value (or failed, which fails the read): the view
        // waits in `loading` until then. A refresh is due when the bridge state moves past the view after it.
        refreshOn: ({ view }) =>
            concat(
                bridgeStateHeld$(sources.bridgeState).pipe(
                    map((): void => undefined),
                    catchError(() => of(undefined))
                ),
                merge(
                    readMachineChanged$(
                        sources.bridgeState,
                        ({ bridgeState }) =>
                            bridgeState?.proofQueueBatchCount !== view.batchCount ||
                            bridgeState.queueCursor !== view.queueCursor
                    ),
                    recheckTrigger$
                )
            ),
        // Every address's view reads through Solana alone; a target's reads its requests from Ethereum too.
        needs: query.target === undefined ? ['solana'] : undefined,
        kind: 'logs',
        transportSupport,
        backoff,
        // The submitting address it is filtered on is its starting data.
        start: { node: 'loading', data: { target: query.target, view: EMPTY_PROOF_QUEUE_BATCHES_VIEW, failedReads: 0 } },
    });
}

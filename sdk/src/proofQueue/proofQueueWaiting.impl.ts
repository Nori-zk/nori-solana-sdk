import { catchError, combineLatest, concat, EMPTY, map, merge, type Observable, of, switchMap } from 'rxjs';
import { type ConnectedReadClients } from '../proofRequest/connectedRead.js';
import { type ProofRequestHistoryAddresses } from '../proofRequest/fetchProofRequestHistory.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import {
    readMachineChanged$,
    readMachineValue$,
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import {
    type EnqueuedProofRequest,
    enqueuedProofRequests$,
    newestEnqueuedProofRequests$,
} from '../rpc/eth/enqueuedProofRequests.js';
import { proofQueueHead$ } from '../rpc/eth/proofQueueHead.js';
import { proofQueueBatchSummaries$ } from '../rpc/solana/proofQueueBatchSummaries.js';
import { bridgeStateHeld$, type ProofQueueBatchesSources, type ProofQueueRequestsQuery } from './proofQueueBatches.impl.js';
import { EMPTY_PROOF_QUEUE_WAITING, type ProofQueueWaiting, ProofQueueWaitingGraph } from './proofQueueWaiting.js';

/** The requests the queue enqueued from `fromRequestId` up to `toRequestId` were not all in its logs. */
export class ProofQueueWaitingNotFoundError extends Error {
    constructor(
        readonly fromRequestId: bigint,
        readonly toRequestId: bigint,
        readonly fromBlock: number,
        readonly toBlock: number
    ) {
        super(
            `The queue's ProofRequested logs between blocks ${fromBlock} and ${toBlock} do not hold every request from ${fromRequestId} to ${toRequestId - 1n}.`
        );
        this.name = 'ProofQueueWaitingNotFoundError';
    }
}

/**
 * Requests by id, each once, oldest first.
 *
 * @param requests The requests, possibly read twice.
 * @returns Each request once, in ascending request id.
 */
const eachOnce = (requests: EnqueuedProofRequest[]): EnqueuedProofRequest[] =>
    [...new Map(requests.map((request) => [request.requestId, request])).values()].sort((a, b) =>
        a.requestId < b.requestId ? -1 : a.requestId > b.requestId ? 1 : 0
    );

/**
 * Starts reading the proof requests no committed batch covers yet, for
 * every submitting address or `query.target`'s, and keeping them current
 * (`ProofQueueWaitingGraph`). The bridge's state and Ethereum's blocks come
 * from their machines, which the app passes in (`sources`) and shares with
 * its batches view: it reads once they are `current`, fails when one fails,
 * and refreshes when one moves past what it read (a new batch or queue
 * cursor, a block past the latest one read), waits for a connection or
 * fails, and on every `recheckTrigger$` emission.
 *
 * Each read asks the queue its `head` at the latest block, an `eth_call` any
 * full node serves:
 * - `head` at the queue cursor: nothing waits, and no log is read.
 * - Otherwise, once a read has read the logs up to a block, the next one
 *   reads only the blocks after it, and keeps the requests still at or
 *   above the queue cursor.
 * - The first read with requests waiting reads the logs back from the latest
 *   block, a block range at a time, until every request from the queue
 *   cursor up to `head` is found, never below the block after the newest
 *   committed batch's output block, every request no batch covers having
 *   been enqueued after it (`query.fromBlock` while the bridge has committed
 *   none). Not finding them all fails the read
 *   (`ProofQueueWaitingNotFoundError`).
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param addresses The queue and program addresses.
 * @param query The submitting address, lowest block and the provider's log query limit.
 * @param sources The bridge state and Ethereum blocks machines it reads from.
 * @param recheckTrigger$ An extra refresh signal, e.g. Nori's stage changing on its websocket.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads may go through, and which first (default: any transport in
 *   the configurer's order). Its sources' machines keep their own.
 * @returns The running machine; `current` carries the waiting requests. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `stop()`: stops the machine.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export function createProofQueueWaitingMachine(
    connections: ChainConnections,
    addresses: ProofRequestHistoryAddresses,
    query: ProofQueueRequestsQuery,
    sources: ProofQueueBatchesSources,
    recheckTrigger$: Observable<unknown> = EMPTY,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) {
    /**
     * The first block a first read searches: the one after the newest
     * committed batch's output block, or `query.fromBlock` while the bridge
     * has committed none.
     *
     * @param clients The clients to read through.
     * @param batchCount How many batches the bridge holds.
     * @returns The block, once.
     */
    const firstUncoveredBlock$ = (clients: ConnectedReadClients, batchCount: bigint): Observable<number> =>
        batchCount === 0n
            ? of(query.fromBlock)
            : clients
                  .solana((rpc) => proofQueueBatchSummaries$(rpc, [batchCount - 1n], addresses.programAddress))
                  .pipe(map(([newest]) => Math.max(query.fromBlock, Number(newest.outputBlockNumber) + 1)));

    /**
     * The requests no batch covers yet, given the queue's head: none while
     * the head is the queue cursor, else the logs after the block read to
     * before, or, on a first read, back from the latest block until each of
     * them is found.
     *
     * @param clients The clients to read through.
     * @param target The submitting address it is filtered on, if any.
     * @param previous What was read before.
     * @param head The queue's head at `latestBlock`.
     * @param queueCursor The bridge's queue cursor.
     * @param batchCount How many batches the bridge holds.
     * @param latestBlock Ethereum's latest block.
     * @returns The waiting requests, oldest first, once.
     */
    const requestsWaiting$ = (
        clients: ConnectedReadClients,
        target: string | undefined,
        previous: ProofQueueWaiting,
        head: bigint,
        queueCursor: bigint,
        batchCount: bigint,
        latestBlock: number
    ): Observable<EnqueuedProofRequest[]> => {
        // Every request enqueued is covered: nothing waits, and no log is read.
        if (head <= queueCursor) return of([]);
        // Read up to a block before: only the blocks after it, keeping what is still waiting.
        const { blockReadTo } = previous;
        if (blockReadTo !== undefined)
            return (
                blockReadTo >= latestBlock
                    ? of([])
                    : clients.ethereum((provider) =>
                          enqueuedProofRequests$(provider, addresses.proofQueueAddress, {
                              fromBlock: blockReadTo + 1,
                              toBlock: latestBlock,
                              fromRequestId: queueCursor,
                              target,
                              maxBlockRangePerQuery: query.maxBlockRangePerQuery,
                          })
                      )
            ).pipe(map((read) => eachOnce([...previous.requests.filter(({ requestId }) => requestId >= queueCursor), ...read])));
        // The first read: back from the latest block until every waiting request is found.
        return firstUncoveredBlock$(clients, batchCount).pipe(
            switchMap((fromBlock) =>
                clients
                    .ethereum((provider) =>
                        newestEnqueuedProofRequests$(
                            provider,
                            addresses.proofQueueAddress,
                            {
                                fromBlock,
                                toBlock: latestBlock,
                                fromRequestId: queueCursor,
                                toRequestId: head,
                                maxBlockRangePerQuery: query.maxBlockRangePerQuery,
                            },
                            head - queueCursor
                        )
                    )
                    .pipe(
                        map((found) => {
                            if (BigInt(found.length) < head - queueCursor)
                                throw new ProofQueueWaitingNotFoundError(queueCursor, head, fromBlock, latestBlock);
                            return found.filter(
                                (request) => target === undefined || request.target.toLowerCase() === target.toLowerCase()
                            );
                        })
                    )
            )
        );
    };

    /**
     * Reads the requests no batch covers yet, from what was read before: the
     * queue's head at the latest block the Ethereum blocks machine holds,
     * then the requests waiting.
     *
     * @param clients The clients to read through.
     * @param target The submitting address it is filtered on, if any.
     * @param previous What was read before.
     * @returns The waiting requests, once.
     */
    const readWaiting$ = (
        clients: ConnectedReadClients,
        target: string | undefined,
        previous: ProofQueueWaiting
    ): Observable<ProofQueueWaiting> =>
        combineLatest([bridgeStateHeld$(sources.bridgeState), readMachineValue$(sources.ethereumBlocks)]).pipe(
            switchMap(([{ queueCursor, batchCount }, { latestBlock, finalizedBlock }]) =>
                clients
                    .ethereum((provider) => proofQueueHead$(provider, addresses.proofQueueAddress, latestBlock))
                    .pipe(
                        switchMap((head) =>
                            requestsWaiting$(clients, target, previous, head, queueCursor, batchCount, latestBlock).pipe(
                                map((requests) => ({ requests, head, queueCursor, blockReadTo: latestBlock, finalizedBlock, latestBlock }))
                            )
                        )
                    )
            )
        );

    return startReadThroughConnectionsMachine(ProofQueueWaitingGraph, {
        connections,
        read: (clients, { target, waiting }) => readWaiting$(clients, target, waiting).pipe(map((read) => ({ target, waiting: read }))),
        // Following once both sources hold a value (or one failed, which fails the read): it waits in `loading` until
        // then. A refresh is due when a source moves past what was read after it.
        refreshOn: ({ waiting }) =>
            concat(
                combineLatest([bridgeStateHeld$(sources.bridgeState), readMachineValue$(sources.ethereumBlocks)]).pipe(
                    map((): void => undefined),
                    catchError(() => of(undefined))
                ),
                merge(
                    readMachineChanged$(sources.bridgeState, ({ bridgeState }) => bridgeState?.queueCursor !== waiting.queueCursor),
                    readMachineChanged$(sources.ethereumBlocks, ({ latestBlock }) => latestBlock > waiting.latestBlock),
                    recheckTrigger$
                )
            ),
        kind: 'logs',
        transportSupport,
        backoff,
        // The submitting address it is filtered on is its starting data.
        start: { node: 'loading', data: { target: query.target, waiting: EMPTY_PROOF_QUEUE_WAITING, failedReads: 0 } },
    });
}

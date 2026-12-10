import { NoriProofRequestQueue__factory } from '@nori-zk/ethereum-solana-bridge';
import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { concatMap, defer, from, last, map, type Observable, reduce, scan, takeWhile } from 'rxjs';
import { blockRanges, MAX_BLOCK_RANGE_PER_QUERY } from './blockRanges.js';
import { type ProofRequest } from './proofRequest.js';
import { ethRpcRead$ } from './ethRpcRead.js';

/** A proof request as its `ProofRequested` log records it, with its collection keys. */
export interface EnqueuedProofRequest extends ProofRequest {
    /** The keys relayed into the request's leaf, as 0x-prefixed words. */
    collectionKeys: string[];
}

/** No requests yet: where the requests read range by range start. */
const noEnqueuedProofRequests: EnqueuedProofRequest[] = [];

export interface EnqueuedProofRequestsQuery {
    /** Lowest block searched. */
    fromBlock: number;
    /** Highest block searched. */
    toBlock: number;
    /** Only requests this submitting address enqueued; every request when omitted. */
    target?: string;
    /** Lowest request id kept. */
    fromRequestId?: bigint;
    /** Request ids from here on are left out. */
    toRequestId?: bigint;
    /** Max blocks per log query, kept under the provider's limits. */
    maxBlockRangePerQuery?: number;
}

/**
 * Requests in ascending request id.
 *
 * @param requests The requests.
 * @returns Them, sorted.
 */
const byRequestId = (requests: EnqueuedProofRequest[]): EnqueuedProofRequest[] =>
    [...requests].sort((a, b) => (a.requestId < b.requestId ? -1 : a.requestId > b.requestId ? 1 : 0));

/**
 * The proof requests enqueued over one block range of a query, from the
 * queue's `ProofRequested` logs, filtered on the indexed `target` when one is
 * given and on the query's request id range: the one log query every read of
 * enqueued requests is made of.
 *
 * @param provider The Ethereum provider used for the read.
 * @param proofQueueAddress The `NoriProofRequestQueue` address.
 * @param query The target and request id range kept.
 * @param range The blocks, from and to.
 * @returns The requests in the range, once.
 */
const enqueuedInRange$ = (
    provider: EthereumProvider,
    proofQueueAddress: string,
    query: EnqueuedProofRequestsQuery,
    [rangeFrom, rangeTo]: [number, number]
): Observable<EnqueuedProofRequest[]> =>
    defer(() => {
        const queue = NoriProofRequestQueue__factory.connect(proofQueueAddress, provider);
        const inIdRange = (requestId: bigint) =>
            (query.fromRequestId === undefined || requestId >= query.fromRequestId) &&
            (query.toRequestId === undefined || requestId < query.toRequestId);
        return ethRpcRead$(
            () => queue.queryFilter(queue.filters.ProofRequested(undefined, query.target), rangeFrom, rangeTo),
            `ProofRequested log query over blocks ${rangeFrom}-${rangeTo} failed.`
        ).pipe(
            map((logs) =>
                logs
                    .filter((log) => inIdRange(log.args.requestId))
                    .map(
                        (log): EnqueuedProofRequest => ({
                            requestId: log.args.requestId,
                            target: log.args.target,
                            slotKey: log.args.slotKey,
                            collectionKeys: [...log.args.collectionKeys],
                            blockNumber: log.blockNumber,
                            transactionHash: log.transactionHash,
                        })
                    )
            )
        );
    });

/**
 * The proof requests enqueued over a block range, from the queue's
 * `ProofRequested` logs, in queue order, with their transaction hashes and
 * collection keys. Logs are queried in block ranges of at most
 * `maxBlockRangePerQuery`, filtered on the indexed `target` when one is
 * given. Reads nothing but logs, so any provider serves it, archive or not.
 *
 * @param provider The Ethereum provider used for every read.
 * @param proofQueueAddress The `NoriProofRequestQueue` address.
 * @param query The block range, and optionally the submitting address and request id range.
 * @returns The requests, in ascending request id, once.
 */
export const enqueuedProofRequests$ = (
    provider: EthereumProvider,
    proofQueueAddress: string,
    query: EnqueuedProofRequestsQuery
): Observable<EnqueuedProofRequest[]> =>
    from(blockRanges(query.fromBlock, query.toBlock, query.maxBlockRangePerQuery ?? MAX_BLOCK_RANGE_PER_QUERY, 'asc')).pipe(
        concatMap((range) => enqueuedInRange$(provider, proofQueueAddress, query, range)),
        reduce((requests, chunk) => [...requests, ...chunk], noEnqueuedProofRequests),
        map(byRequestId)
    );

/**
 * The `wanted` newest proof requests of the query's request id range, from
 * the queue's `ProofRequested` logs, read back from `toBlock` a block range
 * at a time and stopping as soon as that many are found, never below
 * `fromBlock`: requests are enqueued in id order, so the newest ones are
 * found first, and only as many blocks are read as they are spread over.
 * The query names no `target`, so every request in the id range counts
 * towards `wanted`.
 *
 * @param provider The Ethereum provider used for every read.
 * @param proofQueueAddress The `NoriProofRequestQueue` address.
 * @param query The lowest and highest block, and the request id range.
 * @param wanted How many requests the id range holds: the read stops once it has found them.
 * @returns The requests found, in ascending request id, once.
 */
export const newestEnqueuedProofRequests$ = (
    provider: EthereumProvider,
    proofQueueAddress: string,
    query: EnqueuedProofRequestsQuery,
    wanted: bigint
): Observable<EnqueuedProofRequest[]> =>
    from(blockRanges(query.toBlock, query.fromBlock, query.maxBlockRangePerQuery ?? MAX_BLOCK_RANGE_PER_QUERY, 'desc')).pipe(
        concatMap((range) => enqueuedInRange$(provider, proofQueueAddress, query, range)),
        scan((requests, chunk) => [...requests, ...chunk], noEnqueuedProofRequests),
        takeWhile((requests) => BigInt(new Set(requests.map(({ requestId }) => requestId)).size) < wanted, true),
        last(undefined, noEnqueuedProofRequests),
        map(byRequestId)
    );

import { map, NEVER } from 'rxjs';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import {
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
    dueOn,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { enqueuedProofRequests$ } from '../rpc/eth/enqueuedProofRequests.js';
import { type ProofQueueBatchSummary } from '../rpc/solana/proofQueueBatchSummaries.js';
import { ProofQueueBatchRequestsGraph } from './proofQueueBatchRequests.js';

export interface ProofQueueBatchRequestsQuery {
    /** Only this submitting address's requests; every address when omitted. */
    target?: string;
    /** The lowest block to read the first batch's requests from, e.g. the queue's deployment block. */
    fromBlock: number;
    /** Max blocks per log query, kept under the provider's limits. */
    maxBlockRangePerQuery?: number;
}

/**
 * Starts reading one committed batch's requests (only `query.target`'s
 * when given) over the batch's own block range and request id range,
 * through the Ethereum connection. A committed batch never changes, so they
 * are never read again.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param proofQueueAddress The `NoriProofRequestQueue` address.
 * @param batch The batch.
 * @param query The submitting address and the lowest block.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its log reads may go through, and which first (default: any transport
 *   in the configurer's logs order). A log scan over many block ranges is heavy for whichever transport carries it,
 *   so an app reading through a user's wallet may keep it off the wallet with `{ only: ['http', 'websocket'] }`.
 * @returns The running machine; `current` carries the requests. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createProofQueueBatchRequestsMachine = (
    connections: ProofRequestConnections,
    proofQueueAddress: string,
    batch: ProofQueueBatchSummary,
    query: ProofQueueBatchRequestsQuery,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) =>
    startReadThroughConnectionsMachine(ProofQueueBatchRequestsGraph, {
        connections,
        read: (clients, { batch: held, target }) =>
            clients
                .ethereum((provider) =>
                    enqueuedProofRequests$(provider, proofQueueAddress, {
                        fromBlock:
                            held.previousOutputBlockNumber < 0n
                                ? query.fromBlock
                                : Number(held.previousOutputBlockNumber) + 1,
                        toBlock: Number(held.outputBlockNumber),
                        fromRequestId: held.inputQueueCursor,
                        toRequestId: held.outputQueueCursor,
                        target,
                        maxBlockRangePerQuery: query.maxBlockRangePerQuery,
                    })
                )
                .pipe(map((requests) => ({ batch: held, target, requests }))),
        refreshOn: () => dueOn(NEVER),
        kind: 'logs',
        needs: ['ethereum'],
        transportSupport,
        backoff,
        // The batch it is made for, and the submitting address, are its starting data.
        start: { node: 'loading', data: { batch, target: query.target, requests: [], failedReads: 0 } },
    });

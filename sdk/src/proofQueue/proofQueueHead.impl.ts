import { map } from 'rxjs';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { changesOf$, createChainChangesMachine } from '../rpc/connection/chain/chainChanges.impl.js';
import {
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { proofQueueHead$ } from '../rpc/eth/proofQueueHead.js';
import { PROOF_REQUESTED_TOPIC } from '../rpc/eth/topics.js';
import { ProofQueueHeadGraph } from './proofQueueHead.js';

/**
 * Starts reading the queue's head through the Ethereum connection, reading
 * again on each `ProofRequested` the queue emits.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param proofQueueAddress The `NoriProofRequestQueue` address.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads and its `ProofRequested` trigger may go through, and which
 *   first (default: any transport in the configurer's order).
 * @returns The running machine; `current` carries `head`. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createProofQueueHeadMachine = (
    connections: ProofRequestConnections,
    proofQueueAddress: string,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) => {
    const proofRequested = createChainChangesMachine(
        connections.ethereum,
        { address: proofQueueAddress, topics: [PROOF_REQUESTED_TOPIC] },
        transportSupport
    );
    return startReadThroughConnectionsMachine(ProofQueueHeadGraph, {
        connections,
        read: (clients) =>
            clients
                .ethereum((provider) => proofQueueHead$(provider, proofQueueAddress))
                .pipe(map((head) => ({ head }))),
        refreshOn: () => changesOf$(proofRequested),
        needs: ['ethereum'],
        transportSupport,
        backoff,
        owns: [proofRequested],
    });
};

import { map, NEVER } from 'rxjs';
import { type ProofRequestConnections } from './connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { type ReadRetryBackoff, startReadThroughConnectionsMachine, dueOn } from '../rpc/connection/operations/readThroughConnections.impl.js';
import { blockTimestamp$ } from '../rpc/eth/blockTimestamp.js';
import { ProofRequestBlockTimeGraph } from './proofRequestBlockTime.js';

/**
 * Starts reading when the Ethereum block that enqueued a proof request was
 * produced, through the Ethereum connection, once.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param blockNumber The block the proof request was enqueued in.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its read may go through, and which first (default: any transport in the
 *   configurer's order).
 * @returns The running machine; `current` carries `timestampMs`. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createProofRequestBlockTimeMachine = (
    connections: ProofRequestConnections,
    blockNumber: number,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) =>
    startReadThroughConnectionsMachine(ProofRequestBlockTimeGraph, {
        connections,
        read: (clients, held) =>
            clients
                .ethereum((provider) => blockTimestamp$(provider, held.blockNumber))
                .pipe(map((timestampMs) => ({ blockNumber: held.blockNumber, timestampMs }))),
        // A produced block's time never changes.
        refreshOn: () => dueOn(NEVER),
        needs: ['ethereum'],
        transportSupport,
        backoff,
        // The block it is made for is its starting data.
        start: { node: 'loading', data: { blockNumber, timestampMs: undefined, failedReads: 0 } },
    });

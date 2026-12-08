import { NEVER } from 'rxjs';
import { type ProofRequestConnections } from '../../../../proofRequest/connectedRead.js';
import { replaced, transactionFollow$, transactionFollowOf } from '../../../eth/transactionFollow.js';
import { type ApiMethodTransportSupport } from '../../apiMethodTransportSupport.js';
import { changesOf$, createChainChangesMachine } from '../../chain/chainChanges.impl.js';
import { dueOn, type ReadRetryBackoff, startReadThroughConnectionsMachine } from '../readThroughConnections.impl.js';
import { TransactionFollowGraph } from './transactionFollow.js';

/**
 * Starts following an Ethereum transaction by its hash through the Ethereum
 * connection, reading it again on each new block until it is mined or
 * replaced.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param transactionHash The transaction.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads and its new-block trigger may go through, and which first
 *   (default: any transport in the configurer's order).
 * @returns The running machine; `current` carries the transaction as the last read found it. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: closes the new-block trigger it owns.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createTransactionFollowMachine = (
    connections: ProofRequestConnections,
    transactionHash: string,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) => {
    const newBlocks = createChainChangesMachine(connections.ethereum, undefined, transportSupport);
    return startReadThroughConnectionsMachine(TransactionFollowGraph, {
        connections,
        read: (clients, follow) => clients.ethereum((provider) => transactionFollow$(provider, follow)),
        // A mined or replaced transaction does not change again.
        refreshOn: (follow) => (follow.receipt !== undefined || replaced(follow) ? dueOn(NEVER) : changesOf$(newBlocks)),
        needs: ['ethereum'],
        transportSupport,
        backoff,
        owns: [newBlocks],
        // The transaction it is made for is its initial state.
        start: { node: 'loading', data: { ...transactionFollowOf(transactionHash), failedReads: 0 } },
    });
};

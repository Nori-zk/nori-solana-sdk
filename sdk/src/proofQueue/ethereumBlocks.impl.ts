import { forkJoin, map } from 'rxjs';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { changesOf$, createChainChangesMachine } from '../rpc/connection/chain/chainChanges.impl.js';
import {
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { blockNumber$ } from '../rpc/eth/blockNumber.js';
import { EthereumBlocksGraph } from './ethereumBlocks.js';

/**
 * Starts reading Ethereum's latest and finalized blocks through the
 * Ethereum connection, and reading them again on each new block.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads and its new-block trigger may go through, and which first
 *   (default: any transport in the configurer's order).
 * @returns The running machine; `current` carries `latestBlock` and `finalizedBlock`. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createEthereumBlocksMachine = (
    connections: ProofRequestConnections,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) => {
    const newBlocks = createChainChangesMachine(connections.ethereum, undefined, transportSupport);
    return startReadThroughConnectionsMachine(EthereumBlocksGraph, {
        connections,
        read: (clients) =>
            forkJoin([
                clients.ethereum((provider) => blockNumber$(provider, 'latest')),
                clients.ethereum((provider) => blockNumber$(provider, 'finalized')),
            ]).pipe(map(([latestBlock, finalizedBlock]) => ({ latestBlock, finalizedBlock }))),
        refreshOn: () => changesOf$(newBlocks),
        needs: ['ethereum'],
        transportSupport,
        backoff,
        owns: [newBlocks],
    });
};

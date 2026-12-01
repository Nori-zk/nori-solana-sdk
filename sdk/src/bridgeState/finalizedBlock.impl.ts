import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { changesOf$, createChainChangesMachine } from '../rpc/connection/chainChanges.impl.js';
import {
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/readThroughConnections.impl.js';
import { finalizedBlock$ } from '../rpc/eth/finalizedBlock.js';
import { FinalizedBlockGraph } from './finalizedBlock.js';

/**
 * Starts reading Ethereum's latest finalized block through the Ethereum
 * connection, and reading it again on each new block.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param backoff How long a failed read waits before reading again.
 * @returns The running machine; `current` carries `blockNumber` and `timestamp`. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 */
export const createFinalizedBlockMachine = (connections: ProofRequestConnections, backoff: ReadRetryBackoff = {}) => {
    const newBlocks = createChainChangesMachine(connections.ethereum);
    return startReadThroughConnectionsMachine(FinalizedBlockGraph, {
        connections,
        read: (clients) => clients.ethereum((provider) => finalizedBlock$(provider)),
        refreshOn: () => changesOf$(newBlocks),
        needs: ['ethereum'],
        backoff,
        owns: [newBlocks],
    });
};

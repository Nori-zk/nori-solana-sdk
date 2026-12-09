import { combineLatest, map } from 'rxjs';
import { TOKEN_PROGRAM_ADDRESS } from '../program/programs/token.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { fetchProofRequestCountsByTarget$, type ProofRequestHistoryAddresses } from './fetchProofRequestHistory.js';
import { changesOf$, createChainChangesMachine } from '../rpc/connection/chain/chainChanges.impl.js';
import { type ReadRetryBackoff, startReadThroughConnectionsMachine } from '../rpc/connection/operations/readThroughConnections.impl.js';
import { type ProofRequestsByTargetQuery } from '../rpc/eth/proofRequestsByTarget.js';
import { PROOF_REQUESTED_TOPIC } from '../rpc/eth/topics.js';
import { stateAddress$ } from '../rpc/solana/programAddresses.js';
import { createSolanaChangesMachine } from '../rpc/solana/solanaChanges.impl.js';
import { ProofRequestCountsGraph } from './proofRequestCounts.js';

/** The submitting address and block range the counts cover. */
export type ProofRequestCountsQuery = Pick<
    ProofRequestsByTargetQuery,
    'target' | 'fromBlock' | 'toBlock' | 'maxBlockRangePerQuery'
>;

/**
 * Starts counting a submitting address's proof requests, and how many have
 * a proof available, reading through both connections: again each time the
 * queue enqueues a request (`ProofRequested`) or the bridge's state account
 * changes.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param addresses The queue and program addresses.
 * @param query The submitting address and block range.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads and both triggers may go through, and which first (default:
 *   any transport in the configurer's order). It reads logs over many block ranges, heavy for whichever transport
 *   carries them, so an app reading through a user's wallet may keep it off the wallet with
 *   `{ only: ['http', 'websocket'] }`.
 * @returns The running machine; `current` carries `counts`. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `stop()`: stops the machine and its triggers.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createProofRequestCountsMachine = (
    connections: ChainConnections,
    addresses: ProofRequestHistoryAddresses,
    query: ProofRequestCountsQuery,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) => {
    const proofRequested = createChainChangesMachine(
        connections.ethereum,
        { address: addresses.proofQueueAddress, topics: [PROOF_REQUESTED_TOPIC] },
        transportSupport
    );
    // A support the configuration cannot serve on Solana is refused here; the Ethereum trigger made for it stops.
    const stateChanged = (() => {
        try {
            return createSolanaChangesMachine(
                connections.solana,
                { account: stateAddress$(addresses.programAddress ?? TOKEN_PROGRAM_ADDRESS) },
                transportSupport
            );
        } catch (refused) {
            proofRequested.stop();
            throw refused;
        }
    })();
    return startReadThroughConnectionsMachine(ProofRequestCountsGraph, {
        connections,
        read: (clients, { target }) =>
            fetchProofRequestCountsByTarget$(clients, addresses, { ...query, target }).pipe(
                map((counts) => ({ target, counts }))
            ),
        // Following once both chains' changes are; a change on either makes a refresh due.
        refreshOn: () => combineLatest([changesOf$(proofRequested), changesOf$(stateChanged)]),
        kind: 'logs',
        transportSupport,
        backoff,
        owns: [proofRequested, stateChanged],
        // The submitting address is its starting data.
        start: { node: 'loading', data: { target: query.target, counts: undefined, failedReads: 0 } },
    });
};

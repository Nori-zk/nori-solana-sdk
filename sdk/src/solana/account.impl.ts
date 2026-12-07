import { address as addressOf, type Address } from '@solana/kit';
import { map } from 'rxjs';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { gapsOf$ } from '../rpc/connection/chain/chainChanges.impl.js';
import { type ReadRetryBackoff, startReadThroughConnectionsMachine } from '../rpc/connection/operations/readThroughConnections.impl.js';
import { account$, pushedAccount } from '../rpc/solana/account.js';
import { createSolanaChangesMachine } from '../rpc/solana/solanaChanges.impl.js';
import { SolanaAccountGraph } from './account.js';

/**
 * Starts reading a Solana account through the Solana connection, and keeping
 * it current: each push of its subscription is the account, and it is read
 * again after a gap (a new session, a move to polling and back) and on each
 * change found while polling.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param address The account.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads and its account trigger may go through, and which first
 *   (default: any transport).
 * @returns The running machine; `current` carries the account. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createSolanaAccountMachine = (
    connections: ProofRequestConnections,
    address: Address,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) => {
    const accountChanged = createSolanaChangesMachine(connections.solana, { account: address }, transportSupport);
    return startReadThroughConnectionsMachine(SolanaAccountGraph, {
        connections,
        read: (clients, held) =>
            clients
                .solana((rpc) => account$(rpc, addressOf(held.address)))
                .pipe(map((account) => ({ address: held.address, account }))),
        // The account trigger's pushes carry the account: each one is its value, and only the gaps between them are read.
        pushedBy: {
            pushes: () => accountChanged.pushes$,
            value: (push, held) => ({ address: held.address, account: pushedAccount(push) }),
        },
        refreshOn: () => gapsOf$(accountChanged),
        needs: ['solana'],
        transportSupport,
        backoff,
        owns: [accountChanged],
        // The account it is made for is its starting data.
        start: { node: 'loading', data: { address, account: undefined, failedReads: 0 } },
    });
};

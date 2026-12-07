import { type Address } from '@solana/kit';
import { map, shareReplay, switchMap } from 'rxjs';
import { TOKEN_PROGRAM_ADDRESS } from '../program/programs/token.js';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { gapsOf$ } from '../rpc/connection/chain/chainChanges.impl.js';
import { type ReadRetryBackoff, startReadThroughConnectionsMachine } from '../rpc/connection/operations/readThroughConnections.impl.js';
import { pushedAccount } from '../rpc/solana/account.js';
import { createSolanaChangesMachine } from '../rpc/solana/solanaChanges.impl.js';
import { mintedSoFar$, mintedSoFarOf } from '../rpc/solana/tokenBridgeAccounts.js';
import { tokenAccountStorageAddress$ } from '../rpc/solana/tokenBridgeInstructions.js';
import { MintedSoFarGraph } from './mintedSoFar.js';

/**
 * Starts reading how much a recipient has minted so far through the Solana
 * connection, and keeping it current: each push of its
 * `token_account_storage` account's subscription is the amount, and it is
 * read again after a gap (a new session, a move to polling and back) and on
 * each change found while polling.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param recipient The recipient.
 * @param programAddress The Nori program (default: its address).
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads and its account trigger may go through, and which first
 *   (default: any transport).
 * @returns The running machine; `current` carries `minted`. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createMintedSoFarMachine = (
    connections: ProofRequestConnections,
    recipient: Address,
    programAddress: Address = TOKEN_PROGRAM_ADDRESS,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) => {
    const storage$ = tokenAccountStorageAddress$(recipient, programAddress).pipe(shareReplay(1));
    const storageChanged = createSolanaChangesMachine(connections.solana, { account: storage$ }, transportSupport);
    return startReadThroughConnectionsMachine(MintedSoFarGraph, {
        connections,
        read: (clients, held) =>
            clients
                .solana((rpc) => storage$.pipe(switchMap((storage) => mintedSoFar$(rpc, storage, programAddress))))
                .pipe(map((minted) => ({ recipient: held.recipient, minted }))),
        // The storage account trigger's pushes carry the storage account, and so the amount minted so far: each one
        // is its value, and only the gaps between them are read.
        pushedBy: {
            pushes: () => storageChanged.pushes$,
            value: (push, held) => ({ recipient: held.recipient, minted: mintedSoFarOf(pushedAccount(push), programAddress) }),
        },
        refreshOn: () => gapsOf$(storageChanged),
        needs: ['solana'],
        transportSupport,
        backoff,
        owns: [storageChanged],
        // The recipient it is made for is its starting data.
        start: { node: 'loading', data: { recipient, minted: undefined, failedReads: 0 } },
    });
};

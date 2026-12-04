import { type Address } from '@solana/kit';
import { NEVER, switchMap } from 'rxjs';
import { TOKEN_PROGRAM_ADDRESS } from '../program/programs/token.js';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import {
    dueOn,
    readMachineValue$,
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { bridgeUpdatesBefore$ } from '../rpc/solana/bridgeUpdates.js';
import { type createTransactionLogsMachine } from '../solana/transactionLogs.impl.js';
import { PastBridgeUpdatesGraph } from './pastBridgeUpdates.js';

/**
 * Starts reading the bridge's updates that have already landed, once,
 * through the Solana connection: backwards from the newest until `count` are
 * found or the node's history ends. It reads once the state account's
 * transaction logs machine has found where it starts, so every update is
 * read by one of the two or both, and none by neither.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param stateTransactionLogs The running transaction logs machine on the bridge's state account.
 * @param count How many updates to find.
 * @param programAddress The Nori Solana bridge program address.
 * @param backoff How long a failed read waits before reading again.
 * @returns The running machine; `current` carries the updates, oldest first, and whether the node's
 *   history ended before `count` were found. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 */
export const createPastBridgeUpdatesMachine = (
    connections: ProofRequestConnections,
    stateTransactionLogs: ReturnType<typeof createTransactionLogsMachine>,
    count: number,
    programAddress: Address = TOKEN_PROGRAM_ADDRESS,
    backoff: ReadRetryBackoff = {}
) =>
    startReadThroughConnectionsMachine(PastBridgeUpdatesGraph, {
        connections,
        read: (clients) =>
            readMachineValue$(stateTransactionLogs).pipe(
                switchMap(() => clients.solana((rpc) => bridgeUpdatesBefore$(rpc, programAddress, count)))
            ),
        refreshOn: () => dueOn(NEVER),
        needs: ['solana'],
        backoff,
    });

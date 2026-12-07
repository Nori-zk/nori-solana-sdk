import { type Address } from '@solana/kit';
import { map, shareReplay, withLatestFrom } from 'rxjs';
import { TOKEN_PROGRAM_ADDRESS } from '../program/programs/token.js';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { gapsOf$ } from '../rpc/connection/chain/chainChanges.impl.js';
import {
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { bridgeState$, pushedBridgeState } from '../rpc/solana/bridgeState.js';
import { stateAddress$ } from '../rpc/solana/programAddresses.js';
import { createSolanaChangesMachine } from '../rpc/solana/solanaChanges.impl.js';
import { BridgeStateGraph } from './bridgeState.js';

/**
 * Starts reading the bridge program's state account through the Solana
 * connection, and keeping it current: each push of its subscription is the
 * bridge state, and it is read again after a gap (a new session, a move to
 * polling and back) and on each change found while polling.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param programAddress The Nori Solana bridge program address.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads and its state account trigger may go through, and which first
 *   (default: any transport).
 * @returns The running machine; `current` carries the bridge state. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createBridgeStateMachine = (
    connections: ProofRequestConnections,
    programAddress: Address = TOKEN_PROGRAM_ADDRESS,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) => {
    const stateAddress = stateAddress$(programAddress).pipe(shareReplay(1));
    const stateChanged = createSolanaChangesMachine(connections.solana, { account: stateAddress }, transportSupport);
    return startReadThroughConnectionsMachine(BridgeStateGraph, {
        connections,
        read: (clients) =>
            clients.solana((rpc) => bridgeState$(rpc, programAddress)).pipe(map((bridgeState) => ({ bridgeState }))),
        // The state account trigger's pushes carry the bridge state, each with the state account it was pushed for:
        // each one is its value, and only the gaps between them are read.
        pushedBy: {
            pushes: () => stateChanged.pushes$.pipe(withLatestFrom(stateAddress)),
            value: ([push, address]) => ({ bridgeState: pushedBridgeState(address, push, programAddress) }),
        },
        refreshOn: () => gapsOf$(stateChanged),
        needs: ['solana'],
        transportSupport,
        backoff,
        owns: [stateChanged],
    });
};

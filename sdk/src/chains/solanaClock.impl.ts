import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { type ReadRetryBackoff } from '../rpc/connection/operations/readThroughConnections.impl.js';
import { finalizedSlot$ } from '../rpc/solana/slots.js';
import { startChainClockMachine } from './chainClock.impl.js';

/**
 * Starts Solana's clock: which finalized slot Solana is at, on our clock,
 * for the lag of the subscriptions on Solana's websocket, which push at the
 * finalized commitment. It samples `getSlot` over Solana's http only: the
 * lag is measured against a tip that does not come through the websocket it
 * measures, and `slotSubscribe` would push every slot, about 2.5 a second,
 * onto the socket whose pushes Solana's endpoints count.
 *
 * @param connections The two chains, with their running connectivity machines.
 * @param backoff How long a failed sample waits before reading again.
 * @returns The running clock (`ChainClockGraph`), with `close()`.
 * @throws When the app gave Solana no http (`apiMethodTransportSupport.ts`).
 */
export const createSolanaClockMachine = (connections: ProofRequestConnections, backoff: ReadRetryBackoff = {}) =>
    startChainClockMachine(connections, {
        needs: ['solana'],
        transportSupport: { only: ['http'] },
        readPosition: (clients) => clients.solana((rpc) => finalizedSlot$(rpc)),
        backoff,
    });

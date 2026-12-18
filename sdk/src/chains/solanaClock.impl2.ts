import { type ConnectorWithReads } from '../rpc/connection/connections2.js';
import { type ReadRetryBackoff } from '../rpc/connection/operations/readThroughConnections.impl2.js';
import { finalizedSlot$ } from '../rpc/solana/slots.js';
import { type SolanaReadClients, type SolanaReadKind } from '../rpc/solana/solanaConnector2.js';
import { type ChainClock, startChainClockMachine } from './chainClock.impl2.js';

/**
 * Starts Solana's clock: which finalized slot Solana is at, on our clock,
 * for the lag of the subscriptions on Solana's websocket, which push at the
 * finalized commitment. It samples `getSlot` over Solana's http only: the
 * lag is measured against a tip that does not come through the websocket it
 * measures, and `slotSubscribe` would push every slot, about 2.5 a second,
 * onto the socket whose pushes Solana's endpoints count.
 *
 * @param reads The Solana connector's reads.
 * @param backoff How long a failed sample waits before reading again.
 * @returns The running clock (`ChainClockGraph`), with `stop()`.
 */
export const createSolanaClockMachine = (
    reads: ConnectorWithReads<SolanaReadKind, SolanaReadClients, 'http'>,
    backoff: ReadRetryBackoff = {}
): ChainClock =>
    startChainClockMachine({
        connector: reads,
        name: 'solana',
        kind: 'calls',
        support: { only: ['http'] },
        readPosition: (client) => finalizedSlot$(client),
        backoff,
    });

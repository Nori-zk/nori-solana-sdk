import { type ApiMethodTransportSupport, type RequestTransport } from '../rpc/connection/apiMethodTransportSupport2.js';
import { type ConnectorWithReads } from '../rpc/connection/connections2.js';
import { type ReadRetryBackoff } from '../rpc/connection/operations/readThroughConnections.impl2.js';
import { blockNumber$ } from '../rpc/eth/blockNumber.js';
import { type EthereumReadClients, type EthereumReadKind } from '../rpc/eth/ethereumConnector2.js';
import { type ChainClock, startChainClockMachine } from './chainClock.impl2.js';

/**
 * The Ethereum clock reads through http or the wallet, in the configurer's
 * calls order, never through the websocket: a reply on the websocket queues
 * behind the pushes whose lag the clock measures.
 */
const ETHEREUM_CLOCK_TRANSPORT_SUPPORT: ApiMethodTransportSupport<EthereumReadKind, RequestTransport> = { only: ['http', 'wallet'] };

/**
 * Starts Ethereum's clock: which block Ethereum's head is at, on our clock,
 * for the lag of the subscriptions on Ethereum's websocket and wallet, which
 * push at the head. Each sample reads `eth_blockNumber` at the latest block,
 * through http or the wallet, whichever comes first in the configurer's calls
 * order: a tip that does not come through the websocket it measures. The
 * wallet's own pushes are measured against the wallet's reads only when the
 * app gave Ethereum no http.
 *
 * @param reads The Ethereum connector's reads.
 * @param backoff How long a failed sample waits before reading again.
 * @returns The running clock (`ChainClockGraph`), with `stop()`.
 */
export const createEthereumClockMachine = (
    reads: ConnectorWithReads<EthereumReadKind, EthereumReadClients, RequestTransport>,
    backoff: ReadRetryBackoff = {}
): ChainClock =>
    startChainClockMachine({
        connector: reads,
        name: 'ethereum',
        kind: 'calls',
        support: ETHEREUM_CLOCK_TRANSPORT_SUPPORT,
        readPosition: (client) => blockNumber$(client, 'latest'),
        backoff,
    });

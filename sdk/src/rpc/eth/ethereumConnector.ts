import { type RunningMachineSet } from '@yaw-rx/ystate';
import { type Block } from 'ethers';
import { type ChainClock } from '../../chains/chainClock.impl.js';
import { type RequestTransport } from '../connection/apiMethodTransportSupport.js';
import { type ChainChanges } from '../connection/chain/chainChanges.impl.js';
import {
    type ConfiguredTransportChoice,
    type ConnectorModule,
    type ConnectorWithChanges,
    type ConnectorWithClock,
    type HttpTransport,
    type ProbedConnection,
    type SharedConnections,
    type WalletTransport,
    type WebsocketTransport,
} from '../connection/connectors.js';
import { type ConnectionProbeMachine } from '../connection/probe/connectionProbe.impl.js';
import { HttpConnectionGraph } from '../connection/transport/http/httpConnection.js';
import { type JsonRpcReceived, type JsonRpcRequest } from '../connection/transport/websocket/jsonRpc.js';
import { type ReconnectingWebSocketSubject } from '../connection/transport/websocket/websocket.js';
import { WebSocketConnectionWithWrongNetworkGraph } from '../connection/transport/websocket/websocketConnection.js';
import { type EthereumLog, type EthereumNewHead } from './pushes.js';
import { type EthereumLogsFilter } from './topics.js';
import { EthereumWalletConnectionGraph } from './transport/wallet/ethereumWalletConnection.js';

// =====================================================================================================
// Ethereum's concrete types: its own graphs, probe and socket. Nothing here is generic over another chain.
// =====================================================================================================

/** Ethereum's http connection: a running machine over the http connection graph, which asks the node its chain. */
export type EthereumHttpConnection = RunningMachineSet<typeof HttpConnectionGraph.nodes, typeof HttpConnectionGraph.edges>;

/** Ethereum's websocket connection: a node's websocket answers `eth_chainId`, so it runs the graph with `wrongNetwork`. */
export type EthereumWebsocketConnection = RunningMachineSet<
    typeof WebSocketConnectionWithWrongNetworkGraph.nodes,
    typeof WebSocketConnectionWithWrongNetworkGraph.edges
>;

/** Ethereum's websocket socket: JSON-RPC requests out, and what the node sends back in. */
export type EthereumSocket = ReconnectingWebSocketSubject<JsonRpcRequest, JsonRpcReceived>;

/** The connection Ethereum's wallet runs once a wallet is chosen, with its own probe. */
export interface EthereumWalletConnection
    extends ProbedConnection<typeof EthereumWalletConnectionGraph.nodes, ConnectionProbeMachine> {}

/** Ethereum's http transport. */
export interface EthereumHttpTransport
    extends HttpTransport<typeof HttpConnectionGraph.nodes, EthereumHttpConnection, ConnectionProbeMachine> {}

/** Ethereum's websocket transport. */
export interface EthereumWebsocketTransport
    extends WebsocketTransport<
        typeof WebSocketConnectionWithWrongNetworkGraph.nodes,
        EthereumWebsocketConnection,
        ConnectionProbeMachine,
        EthereumSocket
    > {}

/** Ethereum's wallet transport. */
export interface EthereumWalletTransport
    extends WalletTransport<typeof EthereumWalletConnectionGraph.nodes, ConnectionProbeMachine, EthereumWalletConnection> {}

// =====================================================================================================
// The Ethereum connector
// =====================================================================================================

/** Ethereum's chain changes: one call signature per watch, its transport choice limited to what was configured. */
export interface EthereumChanges<TTransportName extends RequestTransport> {
    (logsFilter?: undefined, transportSupport?: ConfiguredTransportChoice<TTransportName>): ChainChanges<EthereumNewHead, Block>;
    (
        logsFilter: EthereumLogsFilter,
        transportSupport?: ConfiguredTransportChoice<TTransportName>
    ): ChainChanges<EthereumLog, EthereumLog>;
}

/**
 * The Ethereum connector over the transports the app configured. A transport that was not configured is `never`, so
 * using it does not compile.
 */
export interface EthereumConnector<TTransportName extends RequestTransport>
    extends ConnectorWithClock<ChainClock>,
        ConnectorWithChanges<EthereumChanges<TTransportName>> {
    http: 'http' extends TTransportName ? EthereumHttpTransport : never;
    websocket: 'websocket' extends TTransportName ? EthereumWebsocketTransport : never;
    wallet: 'wallet' extends TTransportName ? EthereumWalletTransport : never;
}

/** The Ethereum module: it opens the Ethereum connector over what the connections share. */
export type EthereumModule<TTransportName extends RequestTransport> = ConnectorModule<
    SharedConnections<ConnectionProbeMachine>,
    EthereumConnector<TTransportName>
>;

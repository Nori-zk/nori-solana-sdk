export {
    type ChainConnections,
    createConnections,
    type Connections,
    type ConnectionsOptions,
    type Ethereum,
    type Nori,
    type Solana,
} from '../rpc/connection/connections.js';
export { ConnectionsOptionsError } from '../rpc/connection/connectionsOptionsChecks.js';
// The configurer's order of each kind of request, and an API method's transport support applied to it: which
// transports the method's reads and pushes may go through, and which first.
export {
    type ApiMethodTransportSupport,
    type EthereumOrder,
    NoSupportedTransportInConfigurersOrderError,
    type RequestTransport,
    type SubscriptionTransport,
    type TransportChoice,
    TransportsNotProvidedError,
    type TransportsOf,
} from '../rpc/connection/apiMethodTransportSupport.js';
// The network's probe and each connection's: their checks, each one shown as it happens.
export { ConnectionProbeGraph, type ConnectionProbeState } from '../rpc/connection/probe/connectionProbe.js';
export {
    ConnectionNotReadyError,
    type TransportName,
    type TransportState,
} from '../rpc/connection/connectionNotReady.js';
export { NoWalletConfiguredError } from '../rpc/eth/errors.js';
export {
    type ChainRead,
    type ChainTransportName,
    type ConnectedReadClients,
    type ConnectionName,
    type RpcConnection,
    type SolanaRead,
} from '../proofRequest/connectedRead.js';

// A value read through the connections and kept current: an app's own value
// is a graph spreading `readThroughConnectionsOf`, started with
// `startReadThroughConnectionsMachine`, whose read is given the clients.
export {
    readThroughConnectionsOf,
    ReadThroughConnectionsGraph,
    type ReadThroughConnectionsState,
} from '../rpc/connection/operations/readThroughConnections.js';
// One read machine gated on another: `readMachineValue$` gives the other's
// value for the read, `readMachineChanged$` what makes it due again.
export {
    dueOn,
    readMachineChanged$,
    readMachineValue$,
    readThroughConnectionsTransitions,
    startReadThroughConnectionsMachine,
    type ReadRetryBackoff,
    type ReadThroughConnectionsMachineOptions,
    type ReadThroughConnectionsOptions,
    type ReadThroughConnectionsRead,
} from '../rpc/connection/operations/readThroughConnections.impl.js';

// Whether a chain has changed (on Ethereum a new block or a log matching a
// filter, on Solana a new root or a transaction mentioning an address), for
// an app's own machine to read again on: it starts and owns a chain changes
// machine, and its `refreshOn` gates on `changesOf$` of it.
export { ChainChangesGraph, type ChainChangesState } from '../rpc/connection/chain/chainChanges.js';
export {
    changesOf$,
    createChainChangesMachine,
    gapsOf$,
    type ChainChanges,
    type ChainPush,
} from '../rpc/connection/chain/chainChanges.impl.js';
export { createSolanaChangesMachine } from '../rpc/solana/solanaChanges.impl.js';

// A chain's clock: which slot or block the chain is at on our clock, learned from samples of the chain, for the lag
// of the subscriptions on it. Each chain's clock is started by its own `createSolanaClockMachine` or
// `createEthereumClockMachine`; `chainPositionEstimateOf$` gives where the chain is at each slot or block.
export { ChainClockGraph, type ChainClockState } from '../chains/chainClock.js';
export { chainPositionEstimateOf$, type ChainClock, type ChainPositionEstimate } from '../chains/chainClock.impl.js';

// The machines' graphs and states, for showing and gating on each transport.
export { NetworkGraph, type NetworkState } from '../rpc/connection/network.js';
export {
    DEFAULT_CONNECTIVITY_PROBE_URLS,
    defaultProbeUrls,
    type NetworkOptions,
} from '../rpc/connection/probe/probes/network/testEndpointsProbe.impl.js';
export { HttpConnectionGraph, type HttpConnectionState } from '../rpc/connection/transport/http/httpConnection.js';
export {
    WebSocketConnectionGraph,
    type WebSocketConnectionState,
    WebSocketConnectionWithWrongNetworkGraph,
    type WebSocketConnectionWithWrongNetworkState,
} from '../rpc/connection/transport/websocket/websocketConnection.js';
// Each second's count of the requests through a transport's grants (`load$`), and the rate after it.
export { type ConnectionLoad } from '../rpc/connection/transport/http/grants.js';
// Each second's measurements of a websocket's or a wallet's seat pool, and the `only` subscriptions its endpoint will not carry.
export { type SeatPoolMetrics, type SeatPriority, type SeatWarning } from '../rpc/connection/transport/websocket/seatPool.js';
// Each second's messages on a websocket, in and out, by kind (`messagesPerSecond$`).
export { type WebSocketMessagesPerSecond } from '../rpc/connection/transport/websocket/websocketConnection.impl.js';
// The Ethereum wallet: `ethereum.wallet`, whose `walletInUse` holds the account it shares (`account$`).
export {
    EthereumWalletGraph,
    type EthereumWalletState,
    type WalletInfo,
} from '../rpc/eth/transport/wallet/ethereumWallet.js';
// Whether requests can run through the Ethereum wallet in use: `ethereum.wallet.connection$`.
export {
    EthereumWalletConnectionGraph,
    type EthereumWalletConnectionState,
} from '../rpc/eth/transport/wallet/ethereumWalletConnection.js';
// Asking the wallet in use to share an account: `ethereum.wallet.accountShare`.
export { WalletAccountShareGraph, type WalletAccountShareState } from '../rpc/connection/transport/wallet/walletAccountShare.js';
export { type WalletAccountShare } from '../rpc/connection/transport/wallet/walletAccountShare.impl.js';
export { PUBLIC_SOLANA_CLUSTERS, type SolanaCluster, type SolanaRpc } from '../rpc/solana/transport/http.js';
export { PUBLIC_SOLANA_WEBSOCKETS } from '../rpc/solana/transport/websocket.js';
export { DEFAULT_NORI_WEBSOCKET_URL } from '../rpc/nori/noriWebsocket.js';
export {
    requestErrorCode,
    USER_REJECTED_REQUEST,
    type Eip1193EventProvider,
} from '../rpc/eth/eip1193.js';
export type { EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';

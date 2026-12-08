export type { EthereumLogsFilter } from '../rpc/eth/topics.js';
export type { EthereumLog, EthereumNewHead, EthereumPushOf } from '../rpc/eth/pushes.js';
export { ethRpcRead$ } from '../rpc/eth/ethRpcRead.js';
export { blockRanges, MAX_BLOCK_RANGE_PER_QUERY } from '../rpc/eth/blockRanges.js';
export { EthRpcTransportError } from '../rpc/eth/errors.js';
export type { EthereumTransactionReceipt } from '../rpc/eth/transactionReceipt.js';

// A transaction followed by its hash, read through the Ethereum connection on each new block.
export { TransactionFollowGraph, type TransactionFollowState } from '../rpc/connection/operations/transactions/transactionFollow.js';
export { createTransactionFollowMachine } from '../rpc/connection/operations/transactions/transactionFollow.impl.js';
export { type TransactionFollow } from '../rpc/eth/transactionFollow.js';

// What happens to a sent transaction: its receipt, moved by a transaction follow machine it owns.
export {
    TransactionReceiptGraph,
    type TransactionReceiptState,
} from '../rpc/connection/operations/transactions/transactionReceipt.js';
export {
    type BlocksPendingEstimate,
    createTransactionReceiptMachine,
    type TransactionReceiptMachineOptions,
} from '../rpc/connection/operations/transactions/transactionReceipt.impl.js';

// The token bridge's lock of Ether for a Solana recipient, as a call for the transaction machines.
export { lockCall$ } from '../rpc/eth/tokenBridgeCalls.js';

// A recipient's locked tokens on the token bridge as of one block, read through the Ethereum connection once.
export { LockedTokensGraph, type LockedTokensState } from '../tokenBridge/lockedTokens.js';
export { createLockedTokensMachine } from '../tokenBridge/lockedTokens.impl.js';

// Ethereum's clock: which block Ethereum's head is at on our clock (`ChainClockGraph`).
export { createEthereumClockMachine } from '../chains/ethereumClock.impl.js';

// A transaction, sent by a signer of the app's own or the user's wallet; once sent, its receipt machine follows it.
export { TransactionGraph, type TransactionState, type TransactionToSend } from '../rpc/connection/operations/transactions/transaction.js';
export {
    createSignerTransactionMachine,
    createWalletTransactionMachine,
    type SentTransaction,
    type SignerTransactionMachineOptions,
    type TransactionCall,
    type TransactionMachineOptions,
} from '../rpc/connection/operations/transactions/transaction.impl.js';
export { NotReadyToSendError } from '../rpc/connection/operations/transactions/transactionOf.impl.js';

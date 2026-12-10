export { type NoriSolTokenBridge as SolanaBridgeState } from '../program/accounts/noriSolTokenBridge.js';
export type { SolanaSignatureStatus } from '../rpc/solana/signatureStatus.js';
export type { SolanaAccount } from '../rpc/solana/account.js';
export type { SolanaTransactionLogs } from '../rpc/solana/transactionLogs.js';
export type {
    SolanaAccountPush,
    SolanaLogsPush,
    SolanaPush,
    SolanaSignaturePush,
    SolanaSlotPush,
    SolanaWatch,
} from '../rpc/solana/solanaChanges.impl.js';

// Any account, and the logs of the transactions mentioning an address, each read through the Solana connection and kept current.
export { SolanaAccountGraph, type SolanaAccountState } from '../solana/account.js';
export { createSolanaAccountMachine } from '../solana/account.impl.js';
export { TransactionLogsGraph, type TransactionLogsState } from '../solana/transactionLogs.js';
export { createTransactionLogsMachine } from '../solana/transactionLogs.impl.js';

// Solana's clock: which finalized slot Solana is at on our clock (`ChainClockGraph`).
export { createSolanaClockMachine } from '../chains/solanaClock.impl.js';

// The bridge's state and a transaction's status, each read through the Solana connection and kept current.
export { BridgeStateGraph, type BridgeStateState } from '../proofQueue/bridgeState.js';
export { createBridgeStateMachine } from '../proofQueue/bridgeState.impl.js';
export { SignatureStatusGraph, type SignatureStatusState } from '../rpc/connection/operations/transactions/signatureStatus.js';
export { createSignatureStatusMachine } from '../rpc/connection/operations/transactions/signatureStatus.impl.js';

// The bridge program's addresses.
export { proofQueueBatchAddress$, stateAddress$ } from '../rpc/solana/programAddresses.js';
export { solanaRpcRead$ } from '../rpc/solana/solanaRpcRead.js';
export { SolanaRpcTransportError } from '../rpc/solana/errors.js';

// The Solana wallet: `solana.wallet`, whose `walletInUse` holds the account it shares (`account$`).
export { SolanaWalletGraph, type SolanaWalletInfo, type SolanaWalletState } from '../rpc/solana/transport/wallet/solanaWallet.js';
// Whether the Solana wallet in use can sign and send on the cluster's chain: `solana.wallet.connection$`.
export {
    SolanaWalletConnectionGraph,
    type SolanaWalletConnectionState,
} from '../rpc/solana/transport/wallet/solanaWalletConnection.js';
export { NoSolanaWalletConfiguredError } from '../rpc/solana/errors.js';

// The programs' custom error names, for naming a refusal or a revert.
export { programErrorNamesOf, type ProgramErrorNames, TOKEN_PROGRAM_ERROR_NAMES } from '../rpc/solana/programErrors.js';

// A transaction, sent by a signer of the app's own or the user's Solana wallet; once sent, its receipt machine follows it.
export {
    instructionsToSendOf,
    type InstructionToSend,
    SolanaTransactionGraph,
    type SolanaTransactionState,
} from '../rpc/connection/operations/transactions/solanaTransaction.js';
export {
    createSolanaSignerTransactionMachine,
    createSolanaWalletTransactionMachine,
    type SentSolanaTransaction,
    type SolanaTransactionMachineOptions,
} from '../rpc/connection/operations/transactions/solanaTransaction.impl.js';

// What happens to a sent transaction: its receipt, moved by a signature status machine it owns.
export {
    SolanaTransactionReceiptGraph,
    type SolanaTransactionReceiptState,
} from '../rpc/connection/operations/transactions/solanaTransactionReceipt.js';
export {
    createSolanaTransactionReceiptMachine,
    type SolanaTransactionReceiptMachineOptions,
} from '../rpc/connection/operations/transactions/solanaTransactionReceipt.impl.js';

export {
    ASSOCIATED_TOKEN_PROGRAM_ADDRESS,
    associatedTokenAddress$,
    bridgedTokenAddress$,
    mintCall$,
    SPL_TOKEN_PROGRAM_ADDRESS,
    tokenAccountStorageAddress$,
} from '../rpc/solana/tokenBridgeInstructions.js';
export { MintedSoFarGraph, type MintedSoFarState } from '../tokenBridge/mintedSoFar.js';
export { createMintedSoFarMachine } from '../tokenBridge/mintedSoFar.impl.js';
export { TokenBalanceGraph, type TokenBalanceState } from '../tokenBridge/tokenBalance.js';
export { createTokenBalanceMachine } from '../tokenBridge/tokenBalance.impl.js';

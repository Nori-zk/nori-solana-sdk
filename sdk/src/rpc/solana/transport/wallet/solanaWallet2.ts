import { define, type StateUnion } from '@yaw-rx/ystate';
import { walletOf } from '../../../connection/transport/wallet/wallet2.js';

/** A Solana wallet the browser offers, as it registers itself (Wallet Standard). */
export interface SolanaWalletInfo {
    /** The wallet's name, unique among the registered wallets, for display. */
    name: string;
    /** The wallet's icon as a data URI, for display. */
    icon: string;
}

const noWallet: SolanaWalletInfo = { name: '', icon: '' };

/**
 * The user's Solana wallet, which signs and sends the app's Solana transactions (reads go through Solana's RPC):
 * which wallets the browser offers, and which one the app uses (`walletOf`).
 *
 * - `lookingForWallets` asks wallets to register themselves (Wallet Standard `wallet-standard:app-ready`).
 * - A wallet registering itself later (`wallet-standard:register-wallet`) joins `wallets$` while choosing and
 *   `otherWallets$` while one is in use, and is put in use from `noWalletFound`.
 * - `walletInUse.account$` is the account the wallet shares with the app on the cluster's chain: the accounts it
 *   already shares (`standard:connect`, silent, or its `accounts`), and each `standard:events` change of them after.
 */
export const SolanaWalletGraph = define(walletOf(noWallet));

/** The Solana wallet's state: a node of the graph and its data. */
export type SolanaWalletState = StateUnion<typeof SolanaWalletGraph.nodes>;

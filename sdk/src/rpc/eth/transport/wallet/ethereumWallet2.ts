import { define, type StateUnion } from '@yaw-rx/ystate';
import { walletOf } from '../../../connection/transport/wallet/wallet2.js';

/** A wallet the browser offers, as it announces itself (EIP-6963). */
export interface WalletInfo {
    /** Unique per page load. */
    uuid: string;
    /** The wallet's name, for display. */
    name: string;
    /** The wallet's icon as a data URI, for display. */
    icon: string;
    /** The wallet's reverse-DNS id, e.g. `io.metamask`. */
    rdns: string;
}

const noWallet: WalletInfo = { uuid: '', name: '', icon: '', rdns: '' };

/**
 * The user's Ethereum wallet: which wallets the browser offers, and which one the app uses (`walletOf`).
 *
 * - `lookingForWallets` asks wallets to announce themselves (EIP-6963 `eip6963:requestProvider`), also accepting a
 *   legacy `window.ethereum` when none announces itself in time.
 * - A wallet announcing itself later (`eip6963:announceProvider`) joins `wallets$` while choosing and
 *   `otherWallets$` while one is in use, and is put in use from `noWalletFound`.
 * - `walletInUse.account$` is the account the wallet shares with the app: the wallet's `eth_accounts` once its
 *   connection serves, and each `accountsChanged` after.
 */
export const EthereumWalletGraph = define(walletOf(noWallet));

/** The wallet's state: a node of the graph and its data. */
export type EthereumWalletState = StateUnion<typeof EthereumWalletGraph.nodes>;

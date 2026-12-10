import { NEVER, type Observable } from 'rxjs';

/**
 * The user's wallet: which wallets the browser offers, and which one the app uses. Every wallet graph spreads it,
 * the Ethereum wallet's and the Solana wallet's alike; each gives the type of what a wallet says about itself
 * (`TInfo`), and each finds its wallets its own way in its transitions' `$`.
 *
 * - `lookingForWallets` asks the browser's wallets to make themselves known, for a short window. Its three edges
 *   race on that one search.
 * - `noWalletFound`: the browser offers no wallet, and the app can ask the user to install one. A wallet making
 *   itself known later, once installed or enabled, is put in use.
 * - `choosingWallet`: the browser offers several wallets, which `wallets$` emits as more make themselves known. The
 *   app lists them, and the user's choice is put in use.
 * - `walletInUse`: `wallet` is the wallet the app uses. `otherWallets$` emits every other wallet the browser offers,
 *   as more make themselves known, so the app can offer a swap; the user choosing one of them swaps to it.
 *   `account$` emits the address of the account the wallet shares with the app, or `undefined` while it shares
 *   none, as the wallet reports each change.
 *
 * @param noWallet The type of what a wallet says about itself, as the data `walletInUse` holds before it is entered.
 * @returns The nodes and edges.
 */
export const walletOf = <TInfo>(noWallet: TInfo) => {
    const noWallets$: Observable<TInfo[]> = NEVER;
    const noAccount$: Observable<string | undefined> = NEVER;
    return {
        nodes: {
            lookingForWallets: {},
            noWalletFound: {},
            choosingWallet: { wallets$: noWallets$ },
            walletInUse: { wallet: noWallet, otherWallets$: noWallets$, account$: noAccount$ },
        },
        edges: {
            oneWalletFound: { from: 'lookingForWallets', to: 'walletInUse', on: 'foundOneWallet.next' },
            severalWalletsFound: { from: 'lookingForWallets', to: 'choosingWallet', on: 'foundSeveralWallets.next' },
            noWalletFound: { from: 'lookingForWallets', to: 'noWalletFound', on: 'foundNoWallet.next' },
            walletInstalled: { from: 'noWalletFound', to: 'walletInUse', on: 'walletAnnounced.next' },
            walletChosen: { from: 'choosingWallet', to: 'walletInUse', on: 'chooseWallet.next' },
            walletSwapped: { from: 'walletInUse', to: 'walletInUse', on: 'chooseWallet.next' },
        } as const,
    };
};

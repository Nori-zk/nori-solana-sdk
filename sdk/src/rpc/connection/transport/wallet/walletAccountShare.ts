import { define, type StateUnion } from '@yaw-rx/ystate';

/**
 * Asking the user's wallet to share an account with the app: the wallet's permission prompt, `eth_requestAccounts`
 * for an Ethereum wallet and `standard:connect` for a Solana wallet. The account the wallet shares is the wallet
 * machine's `walletInUse.account$`, where an accepted ask shows up. Every node holds why the last ask failed
 * (`lastShareError`), for logs.
 *
 * - `shareAccount()` asks the user to share one: from `notAsking` while the wallet shares no account, and from
 *   `shareDeclined`, as each click is a fresh ask. `askingToShareAccount` sends one ask.
 * - Accepting goes back to `notAsking`. Declining (the wallet's user-rejected error, code 4001) goes to
 *   `shareDeclined`. Any other failure (e.g. -32002, a request already pending) goes back to `notAsking` with the
 *   wallet's error in `lastShareError`.
 * - The wallet's accounts changing while asking or after declining goes back to `notAsking`, so connecting from
 *   inside the wallet ends the ask. The wallet's connection leaving `ready` while asking goes back to `notAsking`
 *   too, as the prompt it held may never answer.
 */
export const WalletAccountShareGraph = define({
    nodes: {
        notAsking: { lastShareError: '' },
        askingToShareAccount: { lastShareError: '' },
        shareDeclined: { lastShareError: '' },
    },
    edges: {
        shareRequested: { from: 'notAsking', to: 'askingToShareAccount', on: 'shareAccount.next' },
        askedAgain: { from: 'shareDeclined', to: 'askingToShareAccount', on: 'shareAccount.next' },
        shareAccepted: { from: 'askingToShareAccount', to: 'notAsking', on: 'shareAccepted.next' },
        userDeclinedShare: { from: 'askingToShareAccount', to: 'shareDeclined', on: 'shareDeclined.next' },
        shareRequestFailed: { from: 'askingToShareAccount', to: 'notAsking', on: 'shareRequestFailed.next' },
        accountsChangedWhileAsking: { from: 'askingToShareAccount', to: 'notAsking', on: 'accountsChanged.next' },
        accountsChangedAfterDecline: { from: 'shareDeclined', to: 'notAsking', on: 'accountsChanged.next' },
        walletLeftReadyWhileAsking: { from: 'askingToShareAccount', to: 'notAsking', on: 'walletLeftReady.next' },
    },
});

/** The share's state: a node of the graph and its data. */
export type WalletAccountShareState = StateUnion<typeof WalletAccountShareGraph.nodes>;

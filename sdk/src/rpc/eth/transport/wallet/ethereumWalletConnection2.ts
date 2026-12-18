import { define, type StateUnion } from '@yaw-rx/ystate';
import { connectionReadyOutcomesEdges } from '../../../connection/connectionReadyOutcomes2.js';
import { connectionOf, wrongNetworkOf } from '../../../connection/connection2.js';
import { pacedOf } from '../../../connection/pacedConnection2.js';

const { nodes, edges } = connectionOf();
const wrongNetwork = wrongNetworkOf();
const ready = nodes.ready;
const paced = pacedOf(ready);

/**
 * Whether requests can run through the Ethereum wallet the app uses (the wallet machine's `walletInUse`): reads go
 * through it when the app gave no Ethereum RPC URL. The machine starts when the wallet machine first has a wallet in
 * use, and every node that keeps requests from running carries what the app needs to tell the user why; none is a
 * dead end.
 *
 * `connecting`, `ready`, `wrongNetwork`, `waitingToRetry` and `offline`, with their edges, are
 * `connectionOf`'s, so reads gate on the wallet exactly as on an HTTP connection; what becomes of `ready` is
 * `connectionReadyOutcomesEdges`; `overwhelmed`, with its edges, is `pacedOf`'s: every request through the wallet
 * takes a turn from its grants. For a wallet, `uri` is its URI (`urn:uuid:` and its uuid), which its grants and its pool are kept by. Unlike an HTTP endpoint, a wallet on
 * another chain is not checked again on a timer: it waits for the user to change chain.
 *
 * - `connecting` forces the wallet's probe, then reads the wallet's chain (`eth_chainId`, then each `chainChanged`).
 *   A wallet that does not answer goes to `waitingToRetry`, which asks again after a wait that doubles with each
 *   consecutive failure (`failedChecks`, reset by an answer).
 * - `ready`: each check its probe passes is the `stillReady` self-loop. A read that fails through the wallet sends
 *   `readFailed`: `ready` to `connecting` at once.
 * - `wrongNetwork`: the wallet is on another chain. The app can tell the user which chain to switch to, and may ask
 *   the wallet to switch, once: `switchToExpectedChain` goes to `askingToSwitchChain`, whose `$` sends one
 *   `wallet_switchEthereumChain` request. Accepting arrives as a normal chain change. Declining (the wallet's
 *   user-rejected error, code 4001) goes to `switchDeclined`, which has no `switchToExpectedChain` edge, so the user
 *   is not asked again until they change chain themselves. A request the wallet fails for any other reason, or
 *   leaves unanswered for `switchTimeoutMs`, goes back to `wrongNetwork` with the reason in `lastSwitchError`, and
 *   the app may ask again.
 * - Any chain change connects again.
 * - The user swapping to another wallet (the wallet machine's `walletSwapped`) connects again, through the wallet
 *   now in use.
 * - The wallet's `disconnect` (it can reach no chain) goes to `waitingToRetry`; its `connect` connects again at
 *   once.
 * - Going offline pauses everything in `offline`; coming back online connects at once.
 * - Its owner, the wallet machine, ends it with `stop()`.
 */
export const EthereumWalletConnectionGraph = define({
    nodes: {
        ...nodes,
        ready,
        ...paced.nodes,
        wrongNetwork: { ...wrongNetwork.nodes.wrongNetwork, lastSwitchError: '' },
        askingToSwitchChain: { ...wrongNetwork.nodes.wrongNetwork },
        switchDeclined: { ...wrongNetwork.nodes.wrongNetwork },
    },
    edges: {
        ...edges,
        ...wrongNetwork.edges,
        ...connectionReadyOutcomesEdges,
        ...paced.edges,

        chainChangedWhileConnecting: { from: 'connecting', to: 'connecting', on: 'walletChangedChain.next' },
        chainChangedWhileWaitingToRetry: { from: 'waitingToRetry', to: 'connecting', on: 'walletChangedChain.next' },
        chainChangedWhileReady: { from: 'ready', to: 'connecting', on: 'walletChangedChain.next' },
        chainChangedWhileOverwhelmed: { from: 'overwhelmed', to: 'connecting', on: 'walletChangedChain.next' },
        chainChangedOnWrongNetwork: { from: 'wrongNetwork', to: 'connecting', on: 'walletChangedChain.next' },
        switchAccepted: { from: 'askingToSwitchChain', to: 'connecting', on: 'walletChangedChain.next' },
        chainChangedAfterDecline: { from: 'switchDeclined', to: 'connecting', on: 'walletChangedChain.next' },

        switchRequested: { from: 'wrongNetwork', to: 'askingToSwitchChain', on: 'switchToExpectedChain.next' },
        userDeclinedSwitch: { from: 'askingToSwitchChain', to: 'switchDeclined', on: 'switchDeclined.next' },
        switchRequestFailed: { from: 'askingToSwitchChain', to: 'wrongNetwork', on: 'switchRequestFailed.next' },
        switchRequestTimedOut: { from: 'askingToSwitchChain', to: 'wrongNetwork', on: 'switchTimedOut.next' },

        walletSwappedWhileConnecting: { from: 'connecting', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedWhileWaitingToRetry: { from: 'waitingToRetry', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedWhileReady: { from: 'ready', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedWhileOverwhelmed: { from: 'overwhelmed', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedOnWrongNetwork: { from: 'wrongNetwork', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedWhileAskingToSwitchChain: { from: 'askingToSwitchChain', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedAfterSwitchDeclined: { from: 'switchDeclined', to: 'connecting', on: 'walletSwapped.next' },

        disconnectedWhileConnecting: { from: 'connecting', to: 'waitingToRetry', on: 'walletDisconnected.next' },
        disconnectedWhileReady: { from: 'ready', to: 'waitingToRetry', on: 'walletDisconnected.next' },
        disconnectedWhileOverwhelmed: { from: 'overwhelmed', to: 'waitingToRetry', on: 'walletDisconnected.next' },
        disconnectedOnWrongNetwork: { from: 'wrongNetwork', to: 'waitingToRetry', on: 'walletDisconnected.next' },
        disconnectedWhileAskingToSwitchChain: { from: 'askingToSwitchChain', to: 'waitingToRetry', on: 'walletDisconnected.next' },
        disconnectedAfterSwitchDeclined: { from: 'switchDeclined', to: 'waitingToRetry', on: 'walletDisconnected.next' },

        wentOfflineWhileAskingToSwitchChain: { from: 'askingToSwitchChain', to: 'offline', on: 'networkWentOffline.next' },
        wentOfflineAfterSwitchDeclined: { from: 'switchDeclined', to: 'offline', on: 'networkWentOffline.next' },
        reconnected: { from: 'waitingToRetry', to: 'connecting', on: 'walletConnected.next' },
    },
});

/** The wallet connection's state: a node of the graph and its data. */
export type EthereumWalletConnectionState = StateUnion<typeof EthereumWalletConnectionGraph.nodes>;

import { define, type StateUnion } from '@yaw-rx/ystate';
import { connectionReadyOutcomesEdges } from '../../../connection/connectionReadyOutcomes2.js';
import { connectionOf, wrongNetworkOf } from '../../../connection/connection2.js';
import { pacedOf } from '../../../connection/pacedConnection2.js';

const { nodes, edges } = connectionOf();
const wrongNetwork = wrongNetworkOf();
const ready = nodes.ready;
const paced = pacedOf(ready);

/**
 * Whether the Solana wallet the app uses (the wallet machine's `walletInUse`) can sign and send the app's
 * transactions on the cluster's chain. The machine starts when the wallet machine first has a wallet in use, and
 * every node that keeps sends from running carries what the app needs to tell the user why; none is a dead end.
 *
 * `connecting`, `ready`, `wrongNetwork`, `waitingToRetry` and `offline`, with their edges, are `connectionOf`'s;
 * what becomes of `ready` is `connectionReadyOutcomesEdges`; `overwhelmed`, with its edges, is `pacedOf`'s: every
 * sign and send through the wallet takes a turn from its grants. For a wallet, `uri` is its URI, which its grants
 * are kept by. Its chain is the cluster's genesis hash: a Wallet Standard chain (`solana:devnet`) is the genesis hash
 * `SOLANA_NETWORKS` gives it. A wallet that does not list the cluster's chain is on another chain; it is not checked
 * again on a timer, and waits for the wallet's chains to change.
 *
 * - `connecting` forces the wallet's probe, then reads the chains the wallet lists. A wallet listing the cluster's
 *   chain that cannot sign and send a transaction (`solana:signAndSendTransaction`) goes to `unsupportedWallet`,
 *   with the reason.
 * - `ready`: each check its probe passes is the `stillReady` self-loop. A send that fails to reach the wallet sends
 *   `readFailed`: `ready` to `connecting` at once.
 * - Any change of the wallet's chains (`standard:events`) connects again; while `ready`, one that leaves the
 *   cluster's chain is `switchedToWrongNetwork`.
 * - Any change of the wallet's features (`standard:events`) while it serves, or while `unsupportedWallet`, connects
 *   again.
 * - The user swapping to another wallet (the wallet machine's `walletSwapped`) connects again, through the wallet
 *   now in use.
 * - Going offline pauses everything in `offline`; coming back online connects at once.
 * - Its owner, the wallet machine, ends it with `stop()`.
 */
export const SolanaWalletConnectionGraph = define({
    nodes: {
        ...nodes,
        ready,
        ...paced.nodes,
        ...wrongNetwork.nodes,
        unsupportedWallet: { uri: '', reason: '' },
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

        walletFoundUnsupported: { from: 'connecting', to: 'unsupportedWallet', on: 'walletUnsupported.next' },
        featuresChangedWhileReady: { from: 'ready', to: 'connecting', on: 'walletChangedFeatures.next' },
        featuresChangedWhileOverwhelmed: { from: 'overwhelmed', to: 'connecting', on: 'walletChangedFeatures.next' },
        walletChangedWhileUnsupported: { from: 'unsupportedWallet', to: 'connecting', on: 'walletChangedFeatures.next' },
        wentOfflineWhileUnsupported: { from: 'unsupportedWallet', to: 'offline', on: 'networkWentOffline.next' },

        walletSwappedWhileConnecting: { from: 'connecting', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedWhileWaitingToRetry: { from: 'waitingToRetry', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedWhileReady: { from: 'ready', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedWhileOverwhelmed: { from: 'overwhelmed', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedOnWrongNetwork: { from: 'wrongNetwork', to: 'connecting', on: 'walletSwapped.next' },
        walletSwappedWhileUnsupported: { from: 'unsupportedWallet', to: 'connecting', on: 'walletSwapped.next' },
    },
});

/** The Solana wallet connection's state: a node of the graph and its data. */
export type SolanaWalletConnectionState = StateUnion<typeof SolanaWalletConnectionGraph.nodes>;

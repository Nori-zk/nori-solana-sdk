import { define, type StateUnion } from '@yaw-rx/ystate';
import { NEVER, type Observable } from 'rxjs';
import { type RpcConnection } from '../proofRequest/connectedRead.js';

const noUnavailableRpcDependencies$: Observable<RpcConnection[]> = NEVER;

/**
 * This graph says where one token deposit is, read from the chains alone,
 * from its mined lock on Ethereum to its recipient's mint on Solana. A token
 * deposit is identified by its lock transaction and its recipient.
 *
 * - A token deposit waits in `waitingForEthFinality` until Ethereum
 *   finalizes the lock's block. It then waits in `waitingForPreviousJobs`
 *   while jobs ahead of the one that will hold it are proved, and in
 *   `waitingForCurrentJobCompletion` while the bridge proves the job that
 *   holds it. It reaches `provedOnSolana` once its batch's root is on
 *   Solana, and `minted` once the recipient's `minted_so_far` covers its
 *   leaf value.
 * - The chains can move a token deposit past a step between two reads while
 *   its connections stay up, for example while the app's tab is throttled in
 *   the background, or when the recipient mints from another device. Each
 *   waiting node therefore has an edge to every later node: from
 *   `waitingForEthFinality` and `waitingForPreviousJobs` to `provedOnSolana`
 *   and `minted`, and from `waitingForCurrentJobCompletion` to `minted`.
 * - The machine is `undetermined` until the lock and the bridge's state have
 *   been read, and again whenever an RPC dependency becomes unavailable.
 *   From there it enters whichever node the chains show.
 * - `minted` ends the token deposit's machine.
 */
export const DepositGraph = define({
    nodes: {
        // The lock and the bridge's state have not been read yet, or an RPC dependency became unavailable.
        // unavailableRpcDependencies$ names the RPC dependencies whose probe has found them disconnected, as that changes;
        // empty while it waits only for its reads.
        undetermined: {
            lockTransactionHash: '',
            recipient: '',
            unavailableRpcDependencies$: noUnavailableRpcDependencies$,
        },
        // Ethereum has not finalized the lock's block yet.
        waitingForEthFinality: { requestId: 0n, requestBlockNumber: 0n },
        // The lock's block is finalized, and there are jobs ahead of the one that will hold the token deposit.
        waitingForPreviousJobs: { requestId: 0n, requestBlockNumber: 0n, jobsAhead: 0n },
        // The bridge is proving the job that holds the token deposit: its request is at or after queue_cursor, its block is at or below the job's finalized block, and it is within the batch size.
        waitingForCurrentJobCompletion: { requestId: 0n, requestBlockNumber: 0n },
        // The token deposit's batch root is on Solana, so the recipient can mint it.
        provedOnSolana: { requestId: 0n, proofQueueBatchIndex: 0n },
        // The recipient's minted_so_far covers the token deposit's leaf value.
        minted: {},
    },
    edges: {
        foundWaitingForEthFinality: { from: 'undetermined', to: 'waitingForEthFinality', on: 'finalityPending.next' },
        foundWaitingForPreviousJobs: { from: 'undetermined', to: 'waitingForPreviousJobs', on: 'previousJobsAhead.next' },
        foundWaitingForCurrentJobCompletion: { from: 'undetermined', to: 'waitingForCurrentJobCompletion', on: 'inCurrentJob.next' },
        foundProvedOnSolana: { from: 'undetermined', to: 'provedOnSolana', on: 'provedOnSolana.next' },
        foundMinted: { from: 'undetermined', to: 'minted', on: 'minted.next' },

        finalizedBehindPreviousJobs: { from: 'waitingForEthFinality', to: 'waitingForPreviousJobs', on: 'previousJobsAhead.next' },
        finalizedIntoCurrentJob: { from: 'waitingForEthFinality', to: 'waitingForCurrentJobCompletion', on: 'inCurrentJob.next' },
        provedOnSolanaWhileWaitingForEthFinality: { from: 'waitingForEthFinality', to: 'provedOnSolana', on: 'provedOnSolana.next' },
        mintedWhileWaitingForEthFinality: { from: 'waitingForEthFinality', to: 'minted', on: 'minted.next' },

        previousJobCommitted: { from: 'waitingForPreviousJobs', to: 'waitingForPreviousJobs', on: 'previousJobsAhead.next' },
        includedInCurrentJob: { from: 'waitingForPreviousJobs', to: 'waitingForCurrentJobCompletion', on: 'inCurrentJob.next' },
        provedOnSolanaWhileWaitingForPreviousJobs: { from: 'waitingForPreviousJobs', to: 'provedOnSolana', on: 'provedOnSolana.next' },
        mintedWhileWaitingForPreviousJobs: { from: 'waitingForPreviousJobs', to: 'minted', on: 'minted.next' },

        currentJobProvedOnSolana: { from: 'waitingForCurrentJobCompletion', to: 'provedOnSolana', on: 'provedOnSolana.next' },
        mintedWhileWaitingForCurrentJobCompletion: { from: 'waitingForCurrentJobCompletion', to: 'minted', on: 'minted.next' },

        mintedSinceProvedOnSolana: { from: 'provedOnSolana', to: 'minted', on: 'minted.next' },

        rpcDependencyBecameUnavailableWhileWaitingForEthFinality: { from: 'waitingForEthFinality', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
        rpcDependencyBecameUnavailableWhileWaitingForPreviousJobs: { from: 'waitingForPreviousJobs', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
        rpcDependencyBecameUnavailableWhileWaitingForCurrentJobCompletion: { from: 'waitingForCurrentJobCompletion', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
        rpcDependencyBecameUnavailableWhileProvedOnSolana: { from: 'provedOnSolana', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
    },
});

/** The token deposit's state: a node of the graph and its data. */
export type DepositState = StateUnion<typeof DepositGraph.nodes>;

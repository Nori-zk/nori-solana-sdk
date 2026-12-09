import { define, type StateUnion } from '@yaw-rx/ystate';
import { NEVER, type Observable } from 'rxjs';
import { type RpcConnection } from '../proofRequest/connectedRead.js';

const noUnavailableRpcDependencies$: Observable<RpcConnection[]> = NEVER;

/**
 * Where the bridge is, from the chains alone: Solana's `latest_head` (the
 * beacon slot the bridge has proved up to) against Ethereum's finalized slot
 * (its finalized block's timestamp as a beacon slot).
 *
 * - The loop: `awaitingFinality`, then `awaitingProof` once Ethereum finalizes
 *   a newer slot, then `updateLanded` once the proof lands as an `update`,
 *   decided on entry: `awaitingFinality` when the update reached Ethereum's
 *   finalized slot, `awaitingProof` when Ethereum had already finalized past
 *   it.
 * - `updateLandedUnexpectedly`: an `update` from any operator while no proof
 *   was in flight, for example a realignment.
 */
export const BridgeStateGraph = define({
    nodes: {
        // Until both sources (the Solana state account, Ethereum's finalized block) hold a value, and again when an RPC dependency becomes unavailable.
        // unavailableRpcDependencies$ names the RPC dependencies whose probe has found them disconnected, as that changes;
        // empty while it waits only for its sources.
        undetermined: { unavailableRpcDependencies$: noUnavailableRpcDependencies$ },
        // An update landed on Solana: decided on entry, against finality.
        updateLanded: { latestHead: 0n, queueCursor: 0n },
        // Solana has proved Ethereum up to its finalized slot: Ethereum's finalized slot is not past latest_head.
        awaitingFinality: { latestHead: 0n, queueCursor: 0n },
        // Finality is past latest_head: the bridge awaits a proof from latest_head to Ethereum's finalized block (jobToBlock).
        awaitingProof: { latestHead: 0n, queueCursor: 0n, jobToBlock: 0n },
    },
    edges: {
        foundAwaitingFinality: { from: 'undetermined', to: 'awaitingFinality', on: 'caughtUp.next' },
        foundAwaitingProof: { from: 'undetermined', to: 'awaitingProof', on: 'finalityPastHead.next' },
        updateReachedFinality: { from: 'updateLanded', to: 'awaitingFinality', on: 'caughtUp.next' },
        updateBehindFinality: { from: 'updateLanded', to: 'awaitingProof', on: 'finalityPastHead.next' },
        finalityArrived: { from: 'awaitingFinality', to: 'awaitingProof', on: 'finalityPastHead.next' },
        proofLanded: { from: 'awaitingProof', to: 'updateLanded', on: 'updateLanded.next' },
        updateLandedUnexpectedly: { from: 'awaitingFinality', to: 'updateLanded', on: 'updateLanded.next' },
        rpcDependencyBecameUnavailableWhileUpdateLanded: { from: 'updateLanded', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
        rpcDependencyBecameUnavailableWhileAwaitingFinality: { from: 'awaitingFinality', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
        rpcDependencyBecameUnavailableWhileAwaitingProof: { from: 'awaitingProof', to: 'undetermined', on: 'rpcDependencyBecameUnavailable.next' },
    },
});

/** The bridge's state: a node of the graph and its data. */
export type BridgeStateState = StateUnion<typeof BridgeStateGraph.nodes>;

import { define, type StateUnion } from '@yaw-rx/ystate';
import { type EthereumTransactionReceipt } from '../../../eth/transactionReceipt.js';

/** The default the graph's nodes are typed by. */
const noReceipt: EthereumTransactionReceipt = { transactionHash: '', blockNumber: 0n, status: null };

/**
 * What happens to a sent Ethereum transaction on the chain, followed by its
 * hash. Its machine owns a transaction follow machine
 * (`TransactionFollowGraph`), whose reads move it.
 *
 * - `pending`: sent, and not yet mined or replaced.
 * - `confirmed` once mined and succeeded, `reverted` once mined and failed,
 *   each with its receipt.
 * - `replaced` once the sender's mined nonce moved past its own with no
 *   receipt for it: another transaction took its nonce.
 * - `confirmed`, `reverted` and `replaced` are terminal.
 */
export const TransactionReceiptGraph = define({
    nodes: {
        pending: { transactionHash: '' },
        confirmed: { transactionHash: '', receipt: noReceipt },
        reverted: { transactionHash: '', receipt: noReceipt },
        replaced: { transactionHash: '' },
    },
    edges: {
        confirmed: { from: 'pending', to: 'confirmed', on: 'confirmed.next' },
        reverted: { from: 'pending', to: 'reverted', on: 'reverted.next' },
        replaced: { from: 'pending', to: 'replaced', on: 'replaced.next' },
    },
});

/** The receipt's state: a node of the graph and its data. */
export type TransactionReceiptState = StateUnion<typeof TransactionReceiptGraph.nodes>;

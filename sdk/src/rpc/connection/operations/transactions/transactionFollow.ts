import { define, type StateUnion } from '@yaw-rx/ystate';
import { type EthereumTransactionReceipt } from '../../../eth/transactionReceipt.js';
import { readThroughConnectionsOf } from '../readThroughConnections.js';

const noNonce: number | undefined = undefined;
const noReceipt: EthereumTransactionReceipt | undefined = undefined;

/**
 * An Ethereum transaction followed by its hash, read through the Ethereum
 * connection (`readThroughConnectionsOf`): read at once, then again on each
 * new block until it is mined or replaced (`transactionFollow$`).
 * `transactionHash`, the transaction it is made for, is its starting data.
 * Each read gives its sender and nonce once the node has known it, the
 * sender's mined nonce, and its receipt once mined.
 */
export const TransactionFollowGraph = define(
    readThroughConnectionsOf({
        transactionHash: '',
        from: '',
        nonce: noNonce,
        receipt: noReceipt,
        minedNonce: 0,
    })
);

/** The transaction follow's state: a node of the graph and its data. */
export type TransactionFollowState = StateUnion<typeof TransactionFollowGraph.nodes>;

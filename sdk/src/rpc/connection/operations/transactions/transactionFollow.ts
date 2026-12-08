import { define, type StateUnion } from '@yaw-rx/ystate';
import { type EthereumTransactionReceipt } from '../../../eth/transactionReceipt.js';
import { readThroughConnectionsOf } from '../readThroughConnections.js';

/**
 * An Ethereum transaction followed by its hash, read through the Ethereum
 * connection (`readThroughConnectionsOf`): read at once, then again on each
 * new block until it is mined or replaced (`transactionFollow$`).
 * `transactionHash`, the transaction it is made for, is its starting data.
 * Each read gives its sender and nonce once the node has known it, the
 * sender's mined nonce, its receipt once mined, the block the read was made
 * at, and the block since which the node has not known it.
 */
export const TransactionFollowGraph = define(
    readThroughConnectionsOf({
        transactionHash: '',
        from: '',
        nonce: undefined as number | undefined,
        receipt: undefined as EthereumTransactionReceipt | undefined,
        minedNonce: 0,
        readAtBlock: 0,
        unknownSinceBlock: undefined as number | undefined,
    })
);

/** The transaction follow's state: a node of the graph and its data. */
export type TransactionFollowState = StateUnion<typeof TransactionFollowGraph.nodes>;

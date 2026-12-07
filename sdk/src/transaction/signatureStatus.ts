import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections.js';
import { type SolanaSignatureStatus } from '../rpc/solana/signatureStatus.js';

/**
 * A Solana transaction's status, read through the Solana connection
 * (`readThroughConnectionsOf`): read at once, then again when the
 * transaction reaches the commitment asked for (`signatureSubscribe`), and,
 * with a `lastValidBlockHeight`, every poll interval meanwhile. `signature`,
 * the transaction it is made for, and `lastValidBlockHeight`, the block
 * height after which its blockhash no longer lands, are its starting data.
 * `status` is `undefined` while the cluster does not know the transaction.
 * `blockHeight` is the finalized block height the last read saw, read while
 * the transaction is unknown and has a `lastValidBlockHeight`. It is not read
 * again once its status reached the commitment, or once the cluster never
 * knew it and `blockHeight` passed `lastValidBlockHeight`, so it never will.
 */
export const SignatureStatusGraph = define(
    readThroughConnectionsOf({
        signature: '',
        lastValidBlockHeight: undefined as number | undefined,
        status: undefined as SolanaSignatureStatus | undefined,
        blockHeight: undefined as number | undefined,
    })
);

/** The signature status's state: a node of the graph and its data. */
export type SignatureStatusState = StateUnion<typeof SignatureStatusGraph.nodes>;

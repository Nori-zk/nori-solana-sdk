import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections.js';

const noLockedTokens: bigint | undefined = undefined;

/**
 * A recipient's locked tokens on the Ethereum token bridge as of one block,
 * read through the Ethereum connection (`readThroughConnectionsOf`) once: a
 * finalized block's state never changes. `recipient` and `blockNumber` are
 * its starting data; `lockedTokens` is `undefined` until read. At a
 * committed proof queue batch's output block, it is the value of the
 * recipient's leaf in that batch.
 */
export const LockedTokensGraph = define(
    readThroughConnectionsOf({
        recipient: '',
        blockNumber: 0,
        lockedTokens: noLockedTokens,
    })
);

/** The locked tokens' state: a node of the graph and its data. */
export type LockedTokensState = StateUnion<typeof LockedTokensGraph.nodes>;

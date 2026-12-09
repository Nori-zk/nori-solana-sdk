import { define, type StateUnion } from '@yaw-rx/ystate';
import { type SolanaSignatureStatus } from '../../../solana/signatureStatus.js';

const noLastValidBlockHeight: number | undefined = undefined;

/** The default the graph's nodes are typed by. */
const noStatus: SolanaSignatureStatus = { slot: 0, confirmationStatus: null, err: null };

/**
 * What happens to a sent Solana transaction on the chain, followed by its
 * signature. Its machine owns a signature status machine
 * (`SignatureStatusGraph`), whose reads move it.
 *
 * - `pending`: sent, with its `signature` and, when known, the
 *   `lastValidBlockHeight` after which its blockhash no longer lands; not
 *   yet at the commitment it is followed to, nor expired.
 * - `confirmed` once it reaches the commitment and succeeded; `reverted` once
 *   it reaches it and failed, with the program error's name (`errorName`);
 *   each with its status.
 * - `expired` once the finalized block height passed its
 *   `lastValidBlockHeight` while the cluster never knew it, so it never will
 *   land. Sending it again is a new transaction, with a new blockhash.
 * - All three are terminal.
 */
export const SolanaTransactionReceiptGraph = define({
    nodes: {
        pending: { signature: '', lastValidBlockHeight: noLastValidBlockHeight },
        confirmed: { signature: '', status: noStatus },
        reverted: { signature: '', status: noStatus, errorName: '' },
        expired: { signature: '', lastValidBlockHeight: 0, blockHeight: 0 },
    },
    edges: {
        confirmed: { from: 'pending', to: 'confirmed', on: 'confirmed.next' },
        reverted: { from: 'pending', to: 'reverted', on: 'reverted.next' },
        expired: { from: 'pending', to: 'expired', on: 'expired.next' },
    },
});

/** The Solana receipt's state: a node of the graph and its data. */
export type SolanaTransactionReceiptState = StateUnion<typeof SolanaTransactionReceiptGraph.nodes>;

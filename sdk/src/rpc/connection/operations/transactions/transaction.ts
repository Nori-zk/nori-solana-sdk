import { define, type StateUnion } from '@yaw-rx/ystate';
import { transactionOf } from './transactionOf.js';

/**
 * An Ethereum transaction to send: the contract, the call's data and the
 * value, and the nonce when one is pinned.
 */
export type TransactionToSend = {
    to: string;
    data: string;
    value: bigint;
    nonce: number | undefined;
};

/** The default the graph's nodes are typed by. */
const noTransaction: TransactionToSend = { to: '', data: '0x', value: 0n, nonce: undefined };

/**
 * One Ethereum transaction, made for one call and sent only on a send
 * request, by a signer of the app's own or by the user's wallet. What
 * happens to it once sent is its receipt (`TransactionReceiptGraph`).
 *
 * - `ready` holds the transaction until a send request. The request is
 *   gated on what sends it (Ethereum's connection for a signer, or the
 *   wallet): usable, it moves to `sending`; not usable, to `notReadyToSend`,
 *   naming what it waits on in `waitingOn`. That node goes back to `ready`
 *   once it is usable, or on `dismiss`; it never sends by itself.
 * - `sending`: the signer or the wallet signs and sends it; one send per
 *   entry. Its outcomes: `sent` with the transaction's hash and sender; the
 *   signer or the user declined to sign, to `declined`; the contract reverted
 *   it at gas estimation, to `refused` with the revert's name; any other
 *   failure (the node unreachable, a nonce clash, the wallet disconnecting
 *   while it asks), to `sendFailed` with the error.
 * - `declined`, `refused` and `sendFailed` accept a send request again,
 *   through the same gate.
 * - `sent` is terminal: the receipt machine following it is then on the
 *   machine (`receipt$`).
 */
export const TransactionGraph = define(
    transactionOf({ transaction: noTransaction }, { errorName: '' }, { transactionHash: '', from: '' })
);

/** The transaction's state: a node of the graph and its data. */
export type TransactionState = StateUnion<typeof TransactionGraph.nodes>;

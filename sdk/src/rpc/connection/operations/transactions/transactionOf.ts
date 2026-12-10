import { type NodeData } from '@yaw-rx/ystate';
import { type RpcConnection } from '../../../../proofRequest/connectedRead.js';

const noWaitingOn: RpcConnection[] = [];

/**
 * A transaction made for what it sends and sent only on a send request, by
 * a signer of the app's own or by the user's wallet. Every chain's
 * transaction graph spreads its nodes and edges, each node with what the
 * transaction is made for (`madeFor`), `refused` with what the chain says
 * about a refusal (`refusal`), and `sent` with what the chain gives for a
 * sent transaction (`sent`).
 *
 * - `ready` holds what it is made for until a send request. The request is
 *   gated on what sends it (the chain's connection for a signer, or the
 *   wallet): usable, it moves to `sending`; not usable, to `notReadyToSend`,
 *   naming what it waits on in `waitingOn`. That node goes back to `ready`
 *   once it is usable, or on `dismiss`; it never sends by itself.
 * - `sending` sends it, once per entry. Its outcomes: `sent`; the signer or
 *   the user declined to sign, to `declined`; the chain refused it before
 *   sending, to `refused`; any other failure, to `sendFailed` with the
 *   error.
 * - `declined`, `refused` and `sendFailed` accept a send request again,
 *   through the same gate.
 * - `sent` is terminal: the receipt machine following it is then on the
 *   machine (`receipt$`).
 *
 * @param madeFor What the transaction is made for, as its defaults.
 * @param refusal What `refused` holds besides it, as its defaults.
 * @param sent What `sent` holds besides it, as its defaults.
 * @returns The nodes and edges.
 */
export const transactionOf = <TMadeFor extends NodeData, TRefusal extends NodeData, TSent extends NodeData>(
    madeFor: TMadeFor,
    refusal: TRefusal,
    sent: TSent
) => ({
    nodes: {
        ready: { ...madeFor },
        notReadyToSend: { ...madeFor, waitingOn: noWaitingOn },
        sending: { ...madeFor },
        declined: { ...madeFor },
        refused: { ...madeFor, ...refusal },
        sendFailed: { ...madeFor, error: '' },
        sent: { ...madeFor, ...sent },
    },
    edges: {
        sendRequested: { from: 'ready', to: 'sending', on: 'send.next' },
        notReadyWhenRequested: { from: 'ready', to: 'notReadyToSend', on: 'send.error' },
        readyToSend: { from: 'notReadyToSend', to: 'ready', on: 'readyToSend.next' },
        dismissed: { from: 'notReadyToSend', to: 'ready', on: 'dismiss.next' },
        sent: { from: 'sending', to: 'sent', on: 'sent.next' },
        declined: { from: 'sending', to: 'declined', on: 'declined.next' },
        refused: { from: 'sending', to: 'refused', on: 'refused.next' },
        failedToSend: { from: 'sending', to: 'sendFailed', on: 'sendFailed.next' },
        sendAgainAfterDecline: { from: 'declined', to: 'sending', on: 'send.next' },
        notReadyAfterDecline: { from: 'declined', to: 'notReadyToSend', on: 'send.error' },
        sendAgainAfterRefusal: { from: 'refused', to: 'sending', on: 'send.next' },
        notReadyAfterRefusal: { from: 'refused', to: 'notReadyToSend', on: 'send.error' },
        sendAgainAfterFailure: { from: 'sendFailed', to: 'sending', on: 'send.next' },
        notReadyAfterFailure: { from: 'sendFailed', to: 'notReadyToSend', on: 'send.error' },
    } as const,
});

import { type RpcConnection } from '../proofRequest/connectedRead.js';

/** The edges from `pending` to each ending, each on the transition of the ending's name. */
type EndingEdges<TEnding extends string> = { [E in TEnding]: { from: 'pending'; to: E; on: `${E}.next` } };

/** The edges from each ending that accepts a send request again: to the sending node, or to `notReadyToSend`. */
type ResendEdges<TResendFrom extends string, TSending extends string> = {
    [E in TResendFrom as `sendAgainAfter${Capitalize<E>}`]: { from: E; to: TSending; on: 'send.next' };
} & {
    [E in TResendFrom as `notReadyAfter${Capitalize<E>}`]: { from: E; to: 'notReadyToSend'; on: 'send.error' };
};

/**
 * A name with its first letter capitalised, as an edge's name joins it.
 *
 * @param name The name.
 * @returns The name, capitalised.
 */
const capitalized = <TName extends string>(name: TName) => `${name[0].toUpperCase()}${name.slice(1)}` as Capitalize<TName>;

/**
 * One transaction, made for what it sends and sent only on a send request,
 * then followed on its chain until it ends. Each chain's transaction graph
 * is built with it, naming what its transaction is made for, the chain's
 * refusal, what a sent one holds and how it can end; a machine on the graph
 * adds its own sending node and that node's outcomes, and is started with
 * `startTransactionMachine`.
 *
 * - `ready` holds what it is made for until a send request. The request is
 *   gated on what sends it (a wallet, or the chain's connection): usable,
 *   it moves to the sending node; not usable, to `notReadyToSend`, naming
 *   what it waits on in `waitingOn`. That node goes back to `ready` once it
 *   is usable, or on `dismiss`; it never sends by itself.
 * - `refused`: the chain refused it before it was sent, with the chain's
 *   refusal. `sendFailed`: anything else kept it from being sent (`error`).
 *   Both accept a send request again, through the same gate.
 * - `pending`: sent, holding what the chain sent it as, and followed on the
 *   chain by a machine of the chain's own, made on entering `pending` and
 *   closed on leaving it, until it ends in one of its endings, each entered
 *   on the transition of the ending's name. The endings in `resendFrom`
 *   accept a send request again; the others are terminal.
 *
 * @param spec
 *   - `sending`: the machine's node that sends the transaction.
 *   - `madeFor`: what the transaction is made for, as the machine's state holds it.
 *   - `refusal`: what the chain's refusal of it holds.
 *   - `sent`: what a sent transaction holds beside what it is made for.
 *   - `endings`: each way it can end, with what that ending holds.
 *   - `resendFrom`: the endings that accept a send request again.
 * @returns The nodes and edges.
 */
export const transactionOf = <
    TSending extends string,
    TMadeFor extends object,
    TRefusal extends object,
    TSent extends object,
    TEndings extends Record<string, object>,
    TResendFrom extends keyof TEndings & string,
>({
    sending,
    madeFor,
    refusal,
    sent,
    endings,
    resendFrom,
}: {
    sending: TSending;
    madeFor: TMadeFor;
    refusal: TRefusal;
    sent: TSent;
    endings: TEndings;
    resendFrom: readonly TResendFrom[];
}) => {
    const endingEdges = Object.fromEntries(
        Object.keys(endings).map((ending) => [ending, { from: 'pending', to: ending, on: `${ending}.next` }])
    ) as EndingEdges<keyof TEndings & string>;
    const resendEdges = Object.fromEntries(
        resendFrom.flatMap((ending) => [
            [`sendAgainAfter${capitalized(ending)}`, { from: ending, to: sending, on: 'send.next' }],
            [`notReadyAfter${capitalized(ending)}`, { from: ending, to: 'notReadyToSend', on: 'send.error' }],
        ])
    ) as ResendEdges<TResendFrom, TSending>;
    return {
        nodes: {
            ready: { ...madeFor },
            notReadyToSend: { ...madeFor, waitingOn: [] as RpcConnection[] },
            refused: { ...madeFor, ...refusal },
            sendFailed: { ...madeFor, error: '' },
            pending: { ...madeFor, ...sent },
            ...endings,
        },
        edges: {
            ...({
                sendRequested: { from: 'ready', to: sending, on: 'send.next' },
                notReadyWhenRequested: { from: 'ready', to: 'notReadyToSend', on: 'send.error' },
                sendAgainAfterRefusal: { from: 'refused', to: sending, on: 'send.next' },
                notReadyAfterRefusal: { from: 'refused', to: 'notReadyToSend', on: 'send.error' },
                sendAgainAfterFailure: { from: 'sendFailed', to: sending, on: 'send.next' },
                notReadyAfterFailure: { from: 'sendFailed', to: 'notReadyToSend', on: 'send.error' },
                readyToSend: { from: 'notReadyToSend', to: 'ready', on: 'readyToSend.next' },
                dismissed: { from: 'notReadyToSend', to: 'ready', on: 'dismiss.next' },
            } as const),
            ...endingEdges,
            ...resendEdges,
        },
    };
};

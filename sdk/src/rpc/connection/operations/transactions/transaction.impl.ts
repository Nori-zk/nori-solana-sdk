import {
    type EdgeDef,
    type IncidenceGraphSetMixin,
    type NodeData,
    type ResolveNodeData,
    type RunningMachine,
    type StateUnion,
    type TransitionDef,
    type TransitionNames,
    type Widen,
} from '@yaw-rx/ystate';
import { dataLength, type Interface, isError, type Provider, type Signer } from 'ethers';
import {
    catchError,
    defer,
    filter,
    map,
    Observable,
    of,
    race,
    ReplaySubject,
    shareReplay,
    Subject,
    switchMap,
    take,
    takeUntil,
    withLatestFrom,
} from 'rxjs';
import { checkTransportSupport, type RpcConnection } from '../../../../proofRequest/connectedRead.js';
import { type ChainConnections } from '../../connections.js';
import {
    type GraphState,
    type RequestOutcome,
    requestOutcomes,
    type StartedMachine,
    stateOf$,
} from '../../../../utils/machines.js';
import { messageOf } from '../../../../utils/messageOf.js';
import { type ApiMethodTransportSupport } from '../../apiMethodTransportSupport.js';
import { ethereumCallsUsable$, forCalls$, transportUsable$ } from '../../connections.js';
import { TransactionGraph, type TransactionToSend } from './transaction.js';
import { createTransactionReceiptMachine, type TransactionReceiptMachineOptions } from './transactionReceipt.impl.js';

/** Thrown in a send request's gate when what sends the transaction is not usable. */
export class NotReadyToSendError extends Error {
    constructor(readonly waitingOn: RpcConnection[]) {
        super(`Not ready to send: waiting on ${waitingOn.join(', ')}.`);
        this.name = 'NotReadyToSendError';
    }
}

/**
 * What a transaction machine is started with: what it is made for, what
 * sends it, the receipt machine following it once sent, and its sending
 * node's transitions.
 */
export interface TransactionMachineStart<
    TNodes extends Record<string, NodeData> & { ready: NodeData; sent: NodeData },
    TEdges extends Record<string, EdgeDef<TNodes>>,
    TReceipt extends { close(): void },
> {
    /** Its starting data in `ready`: what it is made for. */
    ready: TNodes['ready'];
    /** What it is made for, from the data of any node the gate leaves, which each holds. */
    madeForOf: (data: TNodes['ready']) => TNodes['ready'];
    /** Whether what sends it (a wallet, or the chain's connection) is usable, as it changes. */
    usable$: Observable<boolean>;
    /** What a send request waits on while it is not usable. */
    waitingOn: RpcConnection[];
    /** The receipt machine following the transaction, made once it is `sent`, with what `sent` holds. */
    receiptOf: (sent: TNodes['sent']) => TReceipt;
    /**
     * The sending node's transitions, given the machine's states, typed by
     * the graph, and the running machine, the subscriber the requests they
     * make take their turns as.
     */
    ownTransitions: (
        state$: Observable<StateUnion<TNodes>>,
        started$: Observable<RunningMachine>
    ) => Partial<Record<TransitionNames<TEdges>, TransitionDef>>;
}

/**
 * Starts a transaction machine in `ready`, with what it is made for. Every
 * chain's transaction is this machine on its own graph; the chain gives
 * what sends it, its sending node's transitions, and its receipt machine.
 *
 * - A send request is gated on `usable$`: usable, the graph's sending node
 *   takes it; not usable, it moves to `notReadyToSend` with `waitingOn`.
 * - Once it is `sent`, `receiptOf` makes the receipt machine following it,
 *   which this machine owns and closes when it closes.
 *
 * @param graph The graph.
 * @param start What it is made for, what sends it, its receipt machine and its sending node's transitions.
 * @returns The running machine. Its controls and members:
 *   - `send()`: sends it, from `ready`, `declined`, `refused` or `sendFailed`.
 *   - `dismiss()`: leaves `notReadyToSend` for `ready` without sending.
 *   - `receipt$`: the receipt machine following it, once it is `sent`.
 *   - `close()`: stops the machine and closes its receipt machine.
 */
export function startTransactionMachine<
    TNodes extends Record<string, NodeData> & { ready: NodeData; sent: NodeData },
    TEdges extends Record<string, EdgeDef<TNodes>>,
    TReceipt extends { close(): void },
>(graph: IncidenceGraphSetMixin<TNodes, TEdges>, start: TransactionMachineStart<TNodes, TEdges, TReceipt>) {
    const { ready, usable$, waitingOn, receiptOf } = start;
    const send$ = new Subject<void>();
    const dismiss$ = new Subject<void>();
    // It replays, so a receipt machine asked for after `close()` is never made.
    const closed$ = new ReplaySubject<void>(1);
    const started$ = new ReplaySubject<StartedMachine<GraphState>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    const state$ = stateOf$(started$);

    // The receipt machine following the transaction once it is `sent`: one, made with what `sent` holds, kept until
    // this machine closes, and closed then.
    const receipt$ = state$.pipe(
        filter((state) => state.node === 'sent'),
        take(1),
        switchMap(
            (state) =>
                new Observable<TReceipt>((subscriber) => {
                    const receipt = receiptOf(state.data as TNodes['sent']);
                    subscriber.next(receipt);
                    return () => receipt.close();
                })
        ),
        takeUntil(closed$),
        shareReplay(1)
    );

    // What the transaction is made for, kept through the gate.
    const { madeForOf } = start;
    const keep = (_event: unknown, _dest: unknown, source: TNodes['ready']) => madeForOf(source);
    const gate = {
        // A request while what sends it is not usable errors into `notReadyToSend`.
        send: {
            $: () =>
                send$.pipe(
                    withLatestFrom(usable$),
                    map(([, usable]) => {
                        if (!usable) throw new NotReadyToSendError(waitingOn);
                    })
                ),
            next: keep,
            error: (_notReady: unknown, _dest: unknown, source: TNodes['ready']) => ({ ...madeForOf(source), waitingOn }),
        },
        readyToSend: { $: () => usable$.pipe(filter(Boolean)), next: keep },
        dismiss: { $: () => dismiss$, next: keep },
    };

    // It starts `ready`, with what it is made for.
    const entry = 'ready' as Extract<keyof TNodes, string>;
    // The gate and the sending node's transitions, composed here; ystate checks each against the graph's edges.
    const machine = graph
        .implement({
            ...gate,
            // The machine's states are the graph's.
            ...start.ownTransitions(state$ as Observable<StateUnion<TNodes>>, running$),
        } as Parameters<typeof graph.implement>[0])
        .close()
        .start(entry, undefined, { [entry]: ready } as { [K in typeof entry]?: Widen<TNodes[K]> });
    // Its states are the graph's (`StateUnion<TNodes>`), whose node names are strings.
    started$.next(machine as StartedMachine<GraphState>);
    running$.next(machine as RunningMachine);

    return Object.assign(machine, {
        send: () => send$.next(),
        dismiss: () => dismiss$.next(),
        receipt$,
        close: () => {
            machine.stop();
            closed$.next();
        },
    });
}

/** The Ethereum transaction a machine is made for: the contract, the call's data and the value. */
export type TransactionCall = Omit<TransactionToSend, 'nonce'>;

/** A sent Ethereum transaction: what `sent` holds. */
export type SentTransaction = ResolveNodeData<typeof TransactionGraph.nodes, 'sent'>;

/** How an Ethereum transaction machine names a refusal, and retries a failed read. */
export interface TransactionMachineOptions extends TransactionReceiptMachineOptions {
    /** The contract's error ABI, to name a revert at gas estimation. */
    errors?: Interface;
    /**
     * Which of Ethereum's transports its requests may go through, and which
     * first (default: any transport in the configurer's order): the reads
     * following the sent transaction, and, for a signer of the app's own, the
     * send. A wallet's send goes through the wallet.
     */
    transportSupport?: ApiMethodTransportSupport;
}

/** How an Ethereum transaction machine with a signer of the app's own sends: also, the nonce to send with. */
export interface SignerTransactionMachineOptions extends TransactionMachineOptions {
    /**
     * The nonce to send it with. The wallet picks its nonce itself, so only a
     * signer of the app's own takes one.
     */
    nonce?: number;
}

/** How one send ended: sent, with what `sent` holds; or why it was not. */
export type SendResult =
    | { outcome: 'sent'; sent: SentTransaction }
    | { outcome: 'declined' }
    | { outcome: 'refused'; errorName: string }
    | { outcome: 'failed'; error: string };

/** How one send ended: the edge out of `sending` it takes, with that node's data. */
type SendOutcome = RequestOutcome<typeof TransactionGraph, 'sent' | 'declined' | 'contractRefused' | 'failedToSend'>;

/**
 * The edge out of `sending` a send's result takes, with that node's data.
 *
 * @param result How the send ended.
 * @param transaction The transaction it sent.
 * @returns The transition and its data.
 */
const sendOutcomeOf = (result: SendResult, transaction: TransactionToSend): SendOutcome => {
    if (result.outcome === 'sent') return { transition: 'sent', data: result.sent };
    if (result.outcome === 'declined') return { transition: 'declined', data: { transaction } };
    if (result.outcome === 'refused') return { transition: 'refused', data: { transaction, errorName: result.errorName } };
    return { transition: 'sendFailed', data: { transaction, error: result.error } };
};

/**
 * The name of the contract error a refusal's revert data encodes.
 *
 * @param data The revert data, if any.
 * @param errors The contract's error ABI, if given.
 * @returns The error's name, or what is known without it.
 */
const errorNameOf = (data: string | null | undefined, errors: Interface | undefined): string => {
    // An error's data starts with its 4-byte selector; `0x` (a bare `revert()`, or none) carries no error.
    if (!data || dataLength(data) < 4) return 'revert without data';
    return errors?.parseError(data)?.name ?? `revert ${data}`;
};

/**
 * Sends one Ethereum transaction with a signer, once: its nonce when one is
 * pinned. A revert at gas estimation is `refused`, with the contract error's
 * name; the signer or the user declining to sign is `declined`; anything
 * else is `failed`, a nonce clash told as one.
 *
 * @param signer$ The signer, once.
 * @param transaction The transaction.
 * @param errors The contract's error ABI, to name a revert.
 * @returns How the send ended, once.
 */
export function sendTransaction$(
    signer$: Observable<Signer>,
    transaction: TransactionToSend,
    errors: Interface | undefined
): Observable<SendResult> {
    const { to, data, value, nonce } = transaction;
    return signer$.pipe(
        take(1),
        switchMap((signer) => defer(() => signer.sendTransaction({ to, data, value, nonce }))),
        map(
            (response): SendResult => ({
                outcome: 'sent',
                sent: {
                    transaction: { ...transaction, nonce: response.nonce },
                    transactionHash: response.hash,
                    from: response.from,
                },
            })
        ),
        catchError((error: unknown) =>
            of<SendResult>(
                isError(error, 'ACTION_REJECTED')
                    ? { outcome: 'declined' }
                    : isError(error, 'CALL_EXCEPTION')
                      ? { outcome: 'refused', errorName: error.revert?.name ?? errorNameOf(error.data, errors) }
                      : isError(error, 'REPLACEMENT_UNDERPRICED')
                        ? { outcome: 'failed', error: 'The transaction sent before with this nonce is still pending.' }
                        : isError(error, 'NONCE_EXPIRED')
                          ? { outcome: 'failed', error: 'This nonce is used: the transaction sent before with it may have landed.' }
                          : { outcome: 'failed', error: messageOf(error) }
            )
        )
    );
}

/**
 * Starts an Ethereum transaction made for `call` and sent with a signer of
 * the app's own on each send request (`startTransactionMachine`). It starts
 * `ready`; a send request while Ethereum's connection cannot take a call
 * moves to `notReadyToSend`. Once sent, its receipt machine follows it.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param signer The app's Ethereum signer, e.g. an ethers `Wallet`; it sends connected to the machine's own provider
 *   (`signer.connect`), so its requests take the machine's turns. One bound to a provider of the app's own
 *   (`JsonRpcSigner`) sends through that provider.
 * @param call The contract, the call's data and the value.
 * @param options The contract's error ABI, the nonce, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `close()` (`startTransactionMachine`).
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function createSignerTransactionMachine(
    connections: ChainConnections,
    signer: Signer,
    call: TransactionCall,
    options: SignerTransactionMachineOptions = {}
) {
    const transportSupport = options.transportSupport ?? 'any';
    // Refused here, when the machine is made, if the configuration cannot serve the support.
    checkTransportSupport(connections, 'calls', ['ethereum'], transportSupport);
    /**
     * The signer on the machine's provider, so its requests take the
     * machine's turns. A signer bound to a provider of the app's own, which
     * cannot be moved (ethers' `JsonRpcSigner`), sends through that provider
     * as it is.
     */
    const signerOn = (provider: Provider): Signer => {
        try {
            return signer.connect(provider);
        } catch {
            return signer;
        }
    };
    return startTransactionMachine(TransactionGraph, {
        ready: { transaction: { ...call, nonce: options.nonce } },
        madeForOf: ({ transaction }) => ({ transaction }),
        usable$: ethereumCallsUsable$(connections.ethereum, false, transportSupport),
        waitingOn: ['ethereum'],
        receiptOf: ({ transactionHash }) => createTransactionReceiptMachine(connections, transactionHash, options),
        ownTransitions: (state$, started$) => {
            // One send per entry into `sending`, the signer on this machine's provider, so it takes this machine's turns.
            const taking = requestOutcomes(
                state$,
                'sending',
                ({ transaction }: ResolveNodeData<typeof TransactionGraph.nodes, 'sending'>): Observable<SendOutcome> =>
                    started$.pipe(
                        take(1),
                        switchMap((machine) =>
                            forCalls$(
                                connections.ethereum,
                                machine,
                                (provider) => sendTransaction$(defer(() => of(signerOn(provider))), transaction, options.errors),
                                transportSupport
                            )
                        ),
                        catchError((error: unknown) => of<SendResult>({ outcome: 'failed', error: messageOf(error) })),
                        map((result) => sendOutcomeOf(result, transaction))
                    )
            );
            const enter = <TData>(data: TData) => data;
            return {
                sent: { $: () => taking('sent'), next: enter },
                declined: { $: () => taking('declined'), next: enter },
                refused: { $: () => taking('refused'), next: enter },
                sendFailed: { $: () => taking('sendFailed'), next: enter },
            };
        },
    });
}

/**
 * Starts an Ethereum transaction made for `call` and sent through the
 * user's wallet on each send request (`startTransactionMachine`). It starts
 * `ready`; a send request while the wallet is not ready moves to
 * `notReadyToSend`. The wallet disconnecting while it asks ends the send in
 * `sendFailed`. Once sent, its receipt machine follows it.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param call The contract, the call's data and the value.
 * @param options The contract's error ABI, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `close()` (`startTransactionMachine`).
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function createWalletTransactionMachine(
    connections: ChainConnections,
    call: TransactionCall,
    options: TransactionMachineOptions = {}
) {
    // Refused here, when the machine is made, if the configuration cannot serve the support.
    checkTransportSupport(connections, 'calls', ['ethereum'], options.transportSupport ?? 'any');
    const wallet = connections.ethereum.wallet;
    const walletUsable$ = transportUsable$(connections.ethereum, 'wallet');
    return startTransactionMachine(TransactionGraph, {
        ready: { transaction: { ...call, nonce: undefined } },
        madeForOf: ({ transaction }) => ({ transaction }),
        usable$: walletUsable$,
        waitingOn: ['ethereum.wallet'],
        receiptOf: ({ transactionHash }) => createTransactionReceiptMachine(connections, transactionHash, options),
        ownTransitions: (state$, started$) => {
            // One request to the wallet per entry into `sending`, on this machine's turns.
            const taking = requestOutcomes(
                state$,
                'sending',
                ({ transaction }: ResolveNodeData<typeof TransactionGraph.nodes, 'sending'>): Observable<SendOutcome> =>
                    race(
                        sendTransaction$(
                            started$.pipe(
                                take(1),
                                switchMap((machine) => wallet.ready$(machine)),
                                switchMap((provider) => defer(() => provider.getSigner()))
                            ),
                            transaction,
                            options.errors
                        ),
                        // A wallet that disconnects while it asks never answers.
                        walletUsable$.pipe(
                            filter((usable) => !usable),
                            take(1),
                            map((): SendResult => ({
                                outcome: 'failed',
                                error: 'The wallet disconnected before the transaction was sent.',
                            }))
                        )
                    ).pipe(map((result) => sendOutcomeOf(result, transaction)))
            );
            const enter = <TData>(data: TData) => data;
            return {
                sent: { $: () => taking('sent'), next: enter },
                declined: { $: () => taking('declined'), next: enter },
                refused: { $: () => taking('refused'), next: enter },
                sendFailed: { $: () => taking('sendFailed'), next: enter },
            };
        },
    });
}

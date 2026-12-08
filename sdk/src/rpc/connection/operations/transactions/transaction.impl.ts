import { type ResolveNodeData, type RunningMachine } from '@yaw-rx/ystate';
import { dataLength, type Interface, isError, type Provider, type Signer } from 'ethers';
import { catchError, defer, filter, map, type Observable, of, race, ReplaySubject, switchMap, take } from 'rxjs';
import { checkTransportSupport } from '../../../../proofRequest/connectedRead.js';
import { type ChainConnections } from '../../connections.js';
import { atNode, type RequestOutcome, type StartedMachine, stateOf$ } from '../../../../utils/machines.js';
import { messageOf } from '../../../../utils/messageOf.js';
import { type ApiMethodTransportSupport } from '../../apiMethodTransportSupport.js';
import { ethereumCallsUsable$, forCalls$, transportUsable$ } from '../../connections.js';
import { TransactionGraph, type TransactionState, type TransactionToSend } from './transaction.js';
import { sendingTransitions, transactionTransitions, withTransactionControls } from './transactionOf.impl.js';
import { createTransactionReceiptMachine, type TransactionReceiptMachineOptions } from './transactionReceipt.impl.js';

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
type SendOutcome = RequestOutcome<typeof TransactionGraph, 'sent' | 'declined' | 'refused' | 'failedToSend'>;

/** What an Ethereum transaction machine is made for, which each of its nodes holds. */
type MadeFor = { transaction: TransactionToSend };

/**
 * What `sent` holds, as the machine enters it.
 *
 * @param machine The running transaction machine.
 * @returns The sent transaction, once it is sent.
 */
const sent$ = (machine: StartedMachine<TransactionState>): Observable<SentTransaction> =>
    machine.state$.pipe(
        filter(atNode('sent')),
        map(({ data }) => data)
    );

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
 * the app's own on each send request (`transactionOf`). It starts
 * `ready`; a send request while Ethereum's connection cannot take a call
 * moves to `notReadyToSend`. Once sent, its receipt machine follows it.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param signer The app's Ethereum signer, e.g. an ethers `Wallet`; it sends connected to the machine's own provider
 *   (`signer.connect`), so its requests take the machine's turns. One bound to a provider of the app's own
 *   (`JsonRpcSigner`) sends through that provider.
 * @param call The contract, the call's data and the value.
 * @param options The contract's error ABI, the nonce, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `close()` (`withTransactionControls`).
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
    const gate = transactionTransitions<MadeFor>({
        usable$: ethereumCallsUsable$(connections.ethereum, false, transportSupport),
        waitingOn: ['ethereum'],
        madeForOf: ({ transaction }) => ({ transaction }),
    });
    const started$ = new ReplaySubject<StartedMachine<TransactionState>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    // The signer on this machine's provider, so the send takes this machine's turns.
    const sending = sendingTransitions(
        stateOf$(started$),
        ({ transaction }: ResolveNodeData<typeof TransactionGraph.nodes, 'sending'>): Observable<SendOutcome> =>
            running$.pipe(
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
    const machine = TransactionGraph.implement({ ...gate.transitions, ...sending })
        .close()
        .start('ready', undefined, { ready: { transaction: { ...call, nonce: options.nonce } } });
    started$.next(machine);
    running$.next(machine);
    return withTransactionControls(machine, gate, sent$(machine), ({ transactionHash }) =>
        createTransactionReceiptMachine(connections, transactionHash, options)
    );
}

/**
 * Starts an Ethereum transaction made for `call` and sent through the
 * user's wallet on each send request (`transactionOf`). It starts
 * `ready`; a send request while the wallet is not ready moves to
 * `notReadyToSend`. The wallet disconnecting while it asks ends the send in
 * `sendFailed`. Once sent, its receipt machine follows it.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param call The contract, the call's data and the value.
 * @param options The contract's error ABI, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `close()` (`withTransactionControls`).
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
    const gate = transactionTransitions<MadeFor>({
        usable$: walletUsable$,
        waitingOn: ['ethereum.wallet'],
        madeForOf: ({ transaction }) => ({ transaction }),
    });
    const started$ = new ReplaySubject<StartedMachine<TransactionState>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    // The request to the wallet, on this machine's turns.
    const sending = sendingTransitions(
        stateOf$(started$),
        ({ transaction }: ResolveNodeData<typeof TransactionGraph.nodes, 'sending'>): Observable<SendOutcome> =>
            race(
                sendTransaction$(
                    running$.pipe(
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
    const machine = TransactionGraph.implement({ ...gate.transitions, ...sending })
        .close()
        .start('ready', undefined, { ready: { transaction: { ...call, nonce: undefined } } });
    started$.next(machine);
    running$.next(machine);
    return withTransactionControls(machine, gate, sent$(machine), ({ transactionHash }) =>
        createTransactionReceiptMachine(connections, transactionHash, options)
    );
}

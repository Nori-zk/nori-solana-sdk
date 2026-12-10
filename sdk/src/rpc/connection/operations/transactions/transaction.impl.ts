import { type ResolveNodeData, type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import {
    dataLength,
    type Interface,
    isError,
    type Provider,
    type Signer,
    type TransactionResponse,
} from 'ethers';
import { catchError, defer, filter, map, type Observable, of, race, ReplaySubject, switchMap, take, throwError } from 'rxjs';
import { checkTransportSupport } from '../../../../proofRequest/connectedRead.js';
import { NoWalletConfiguredError } from '../../../eth/errors.js';
import { type ChainConnections } from '../../connections.js';
import { currentNode$ } from '../../../../utils/machines.js';
import { messageOf } from '../../../../utils/messageOf.js';
import { type ApiMethodTransportSupport } from '../../apiMethodTransportSupport.js';
import { ethereumCallsUsable$, forCalls$, transportUsable$ } from '../../connections.js';
import { type RequestResult } from '../../transport/http/grants.js';
import { TransactionGraph, type TransactionToSend } from './transaction.js';
import { transactionTransitions, withTransactionControls } from './transactionOf.impl.js';
import { createTransactionReceiptMachine, type TransactionReceiptMachineOptions } from './transactionReceipt.impl.js';
import { isNode, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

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

/** How one send came back: the signer's response, or what it failed with. */
type SendResult = RequestResult<TransactionResponse>;

/** What an Ethereum transaction machine is made for, which each of its nodes holds. */
type MadeFor = { transaction: TransactionToSend };

/**
 * What `sent` holds, as the machine enters it.
 *
 * @param machine The running transaction machine.
 * @returns The sent transaction, once it is sent.
 */
const sent$ = (machine: RunningMachineSet<typeof TransactionGraph.nodes, typeof TransactionGraph.edges>): Observable<SentTransaction> =>
    machine.state$.pipe(
        filter(isNode('sent')),
        map(({ data }) => data)
    );

/**
 * Whether a send was sent: the signer answered with the transaction's response.
 *
 * @param result How the send came back.
 * @returns `true` when it was sent.
 */
const isSent = (result: SendResult) => 'answered' in result;

/**
 * Whether the send failed.
 *
 * @param result How the send came back.
 * @returns `true` when it failed.
 */
const isFailed = (result: SendResult) => 'failed' in result;

/**
 * Whether the signer or the user declined to sign.
 *
 * @param failed What the send failed with.
 * @returns `true` when it was declined.
 */
const isDeclined = (failed: unknown) => isError(failed, 'ACTION_REJECTED');

/**
 * Whether the contract refused the call: a revert at gas estimation.
 *
 * @param failed What the send failed with.
 * @returns `true` when it was refused.
 */
const isRefused = (failed: unknown) => isError(failed, 'CALL_EXCEPTION');

/**
 * Whether the send failed in any other way.
 *
 * @param failed What the send failed with.
 * @returns `true` when it was neither declined nor refused.
 */
const isSendFailed = (failed: unknown) => !isDeclined(failed) && !isRefused(failed);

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
 * What a failed send failed with, a nonce clash told as one.
 *
 * @param error What the send failed with.
 * @returns The message `sendFailed` holds.
 */
const sendFailureMessage = (error: unknown): string =>
    isError(error, 'REPLACEMENT_UNDERPRICED')
        ? 'The transaction sent before with this nonce is still pending.'
        : isError(error, 'NONCE_EXPIRED')
          ? 'This nonce is used: the transaction sent before with it may have landed.'
          : messageOf(error);

/**
 * Sends one Ethereum transaction with a signer, once: its nonce when one is
 * pinned.
 *
 * @param signer$ The signer, once.
 * @param transaction The transaction.
 * @returns How the send came back, once: the signer's response, or what it failed with.
 */
export function sendTransaction$(signer$: Observable<Signer>, transaction: TransactionToSend): Observable<SendResult> {
    const { to, data, value, nonce } = transaction;
    return signer$.pipe(
        take(1),
        switchMap((signer) => defer(() => signer.sendTransaction({ to, data, value, nonce }))),
        map((response): SendResult => ({ answered: response })),
        catchError((error: unknown) => of<SendResult>({ failed: error }))
    );
}

/**
 * Starts an Ethereum transaction made for `call` and sent with a signer of
 * the app's own on each send request (`transactionOf`). It starts
 * `ready`; a send request while Ethereum's connection cannot take a call
 * moves to `notReadyToSend`. Once sent, its receipt machine follows it. A
 * revert at gas estimation is `refused`, with the contract error's name; the
 * signer or the user declining to sign is `declined`; anything else is
 * `sendFailed`, a nonce clash told as one.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param signer The app's Ethereum signer, e.g. an ethers `Wallet`; it sends connected to the machine's own provider
 *   (`signer.connect`), so its requests take the machine's turns. One bound to a provider of the app's own
 *   (`JsonRpcSigner`) sends through that provider.
 * @param call The contract, the call's data and the value.
 * @param options The contract's error ABI, the nonce, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `stop()` (`withTransactionControls`).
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
    const started$ = new ReplaySubject<RunningMachineSet<typeof TransactionGraph.nodes, typeof TransactionGraph.edges>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    // One send per entry into `sending`, the signer on this machine's provider, so it takes this machine's turns.
    const sendResult$ = runOnceOnEntry$(
        currentNode$(started$),
        'sending',
        ({ transaction }): Observable<SendResult> =>
            running$.pipe(
                take(1),
                switchMap((machine) =>
                    forCalls$(
                        connections.ethereum,
                        machine,
                        (provider) => sendTransaction$(defer(() => of(signerOn(provider))), transaction),
                        transportSupport
                    )
                ),
                catchError((error: unknown) => of<SendResult>({ failed: error }))
            )
    );
    // What each send that failed failed with.
    const sendFailure$ = sendResult$.pipe(
        filter(isFailed),
        map(({ failed }) => failed)
    );
    const machine = TransactionGraph.implement({
        ...gate.transitions,
        sent: {
            $: () => sendResult$.pipe(filter(isSent)),
            next: ({ answered }, _dest, { transaction }) => ({
                transaction: { ...transaction, nonce: answered.nonce },
                transactionHash: answered.hash,
                from: answered.from,
            }),
        },
        declined: {
            $: () => sendFailure$.pipe(filter(isDeclined)),
            next: (_declined, _dest, { transaction }) => ({ transaction }),
        },
        refused: {
            $: () => sendFailure$.pipe(filter(isRefused)),
            next: (failed, _dest, { transaction }) => ({
                transaction,
                errorName: failed.revert?.name ?? errorNameOf(failed.data, options.errors),
            }),
        },
        sendFailed: {
            $: () => sendFailure$.pipe(filter(isSendFailed)),
            next: (failed, _dest, { transaction }) => ({ transaction, error: sendFailureMessage(failed) }),
        },
    })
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
 * `sendFailed`. Once sent, its receipt machine follows it. A revert at gas
 * estimation is `refused`, with the contract error's name; the user
 * declining to sign is `declined`; anything else is `sendFailed`.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param call The contract, the call's data and the value.
 * @param options The contract's error ABI, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `stop()` (`withTransactionControls`).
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
    const started$ = new ReplaySubject<RunningMachineSet<typeof TransactionGraph.nodes, typeof TransactionGraph.edges>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    // One request to the wallet per entry into `sending`, on this machine's turns.
    const sendResult$ = runOnceOnEntry$(
        currentNode$(started$),
        'sending',
        ({ transaction }): Observable<SendResult> =>
            race(
                sendTransaction$(
                    running$.pipe(
                        take(1),
                        switchMap((machine) =>
                            wallet === undefined ? throwError(() => new NoWalletConfiguredError()) : wallet.ready$(machine)
                        ),
                        switchMap((provider) => defer(() => provider.getSigner()))
                    ),
                    transaction
                ),
                // A wallet that disconnects while it asks never answers.
                walletUsable$.pipe(
                    filter((usable) => !usable),
                    take(1),
                    map((): SendResult => ({ failed: new Error('The wallet disconnected before the transaction was sent.') }))
                )
            )
    );
    // What each send that failed failed with.
    const sendFailure$ = sendResult$.pipe(
        filter(isFailed),
        map(({ failed }) => failed)
    );
    const machine = TransactionGraph.implement({
        ...gate.transitions,
        sent: {
            $: () => sendResult$.pipe(filter(isSent)),
            next: ({ answered }, _dest, { transaction }) => ({
                transaction: { ...transaction, nonce: answered.nonce },
                transactionHash: answered.hash,
                from: answered.from,
            }),
        },
        declined: {
            $: () => sendFailure$.pipe(filter(isDeclined)),
            next: (_declined, _dest, { transaction }) => ({ transaction }),
        },
        refused: {
            $: () => sendFailure$.pipe(filter(isRefused)),
            next: (failed, _dest, { transaction }) => ({
                transaction,
                errorName: failed.revert?.name ?? errorNameOf(failed.data, options.errors),
            }),
        },
        sendFailed: {
            $: () => sendFailure$.pipe(filter(isSendFailed)),
            next: (failed, _dest, { transaction }) => ({ transaction, error: sendFailureMessage(failed) }),
        },
    })
        .close()
        .start('ready', undefined, { ready: { transaction: { ...call, nonce: undefined } } });
    started$.next(machine);
    running$.next(machine);
    return withTransactionControls(machine, gate, sent$(machine), ({ transactionHash }) =>
        createTransactionReceiptMachine(connections, transactionHash, options)
    );
}

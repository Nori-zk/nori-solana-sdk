import { type ResolveNodeData, type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import {
    address,
    appendTransactionMessageInstructions,
    createTransactionMessage,
    getBase58Decoder,
    getBase64EncodedWireTransaction,
    getBase64Encoder,
    getSignatureFromTransaction,
    type Instruction,
    isSignerRole,
    isSolanaError,
    isTransactionSendingSigner,
    pipe,
    setTransactionMessageFeePayerSigner,
    setTransactionMessageLifetimeUsingBlockhash,
    signAndSendTransactionMessageWithSigners,
    signature as signatureOf,
    signTransactionMessageWithSigners,
    SOLANA_ERROR__JSON_RPC__SERVER_ERROR_SEND_TRANSACTION_PREFLIGHT_FAILURE,
    type TransactionSigner,
} from '@solana/kit';
import { catchError, defer, filter, map, type Observable, of, race, ReplaySubject, switchMap, take, throwError } from 'rxjs';
import { NoSolanaWalletConfiguredError } from '../../../solana/errors.js';
import { checkTransportSupport } from '../../../../proofRequest/connectedRead.js';
import { type ChainConnections } from '../../connections.js';
import { currentNode$ } from '../../../../utils/machines.js';
import { messageOf } from '../../../../utils/messageOf.js';
import { requestErrorCode, USER_REJECTED_REQUEST } from '../../../eth/eip1193.js';
import { refusalOf, TOKEN_PROGRAM_ERROR_NAMES } from '../../../solana/programErrors.js';
import { solanaRpcRead$ } from '../../../solana/solanaRpcRead.js';
import { ConnectionNotReadyError } from '../../connectionNotReady.js';
import { forSolana$, type Solana, solanaCallsUsable$, solanaWalletUsable$ } from '../../connections.js';
import { type RequestResult } from '../../transport/http/grants.js';
import {
    type InstructionToSend,
    instructionsToSendOf,
    SolanaTransactionGraph,
} from './solanaTransaction.js';
import {
    createSolanaTransactionReceiptMachine,
    type SolanaTransactionReceiptMachineOptions,
} from './solanaTransactionReceipt.impl.js';
import { transactionTransitions, withTransactionControls } from './transactionOf.impl.js';
import { isNode, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

/** A sent Solana transaction: what `sent` holds. */
export type SentSolanaTransaction = ResolveNodeData<typeof SolanaTransactionGraph.nodes, 'sent'>;

/**
 * How a Solana transaction machine names a program's refusal, which
 * commitment its receipt waits for, and retries a failed read. The
 * transport support is for the reads following the sent transaction and
 * their signature trigger; the send goes through what sends it.
 */
export type SolanaTransactionMachineOptions = Omit<SolanaTransactionReceiptMachineOptions, 'instructions'>;

/** A sent transaction's signature, and the last block height its blockhash is valid at. */
type SentSignature = Pick<SentSolanaTransaction, 'signature' | 'lastValidBlockHeight'>;

/** How one send came back: the sent transaction's signature, or what it failed with. */
type SendResult = RequestResult<SentSignature>;

/**
 * The instructions to send, for the signer that signs them: each account
 * at the signer's address with a signer role is signed by it.
 *
 * @param instructions The instructions as the machine's state holds them.
 * @param signer The signer that pays the fee and signs.
 * @returns The instructions.
 */
const instructionsOf = (instructions: InstructionToSend[], signer: TransactionSigner): Instruction[] =>
    instructions.map(({ programAddress, accounts, data }) => ({
        programAddress: address(programAddress),
        accounts: accounts.map(({ address: account, role }) =>
            isSignerRole(role) && account === signer.address
                ? { address: signer.address, role, signer }
                : { address: address(account), role }
        ),
        data: getBase64Encoder().encode(data),
    }));

/** What a Solana transaction machine is made for, which each of its nodes holds. */
type MadeFor = { instructions: InstructionToSend[] };

/**
 * What `sent` holds, as the machine enters it.
 *
 * @param machine The running transaction machine.
 * @returns The sent transaction, once it is sent.
 */
const sent$ = (machine: RunningMachineSet<typeof SolanaTransactionGraph.nodes, typeof SolanaTransactionGraph.edges>): Observable<SentSolanaTransaction> =>
    machine.state$.pipe(
        filter(isNode('sent')),
        map(({ data }) => data)
    );

/**
 * Whether a send was sent: a signed transaction went out, answered or not.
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
const isDeclined = (failed: unknown) => requestErrorCode(failed) === USER_REJECTED_REQUEST;

/**
 * Whether the program refused it: a preflight simulation it failed.
 *
 * @param failed What the send failed with.
 * @returns `true` when it was refused.
 */
const isRefused = (failed: unknown) => isSolanaError(failed, SOLANA_ERROR__JSON_RPC__SERVER_ERROR_SEND_TRANSACTION_PREFLIGHT_FAILURE);

/**
 * Whether the send failed in any other way.
 *
 * @param failed What the send failed with.
 * @returns `true` when it was neither declined nor refused.
 */
const isSendFailed = (failed: unknown) => !isDeclined(failed) && !isRefused(failed);

/**
 * Sends one Solana transaction, once: its instructions with a recent
 * blockhash, signed and fee-paid by `signer`. A signer that sends (a
 * wallet) sends it itself; any other signs it, and it is sent through
 * Solana's connection. A signed transaction whose send got no answer counts
 * as sent, as it may have landed, and its receipt tells.
 *
 * @param solana The Solana chain.
 * @param subscriber The machine sending it, whose turns its requests take.
 * @param signer The signer that pays the fee and signs.
 * @param instructions The instructions.
 * @returns How the send came back, once: the sent transaction's signature, or what it failed with.
 */
export function sendSolanaTransaction$(
    solana: Solana,
    subscriber: RunningMachine,
    signer: TransactionSigner,
    instructions: InstructionToSend[]
): Observable<SendResult> {
    const sentWith =
        (lastValidBlockHeight: bigint) =>
        (signature: string): SendResult => ({
            answered: { signature, lastValidBlockHeight: Number(lastValidBlockHeight) },
        });
    return forSolana$(solana, subscriber, (rpc) =>
        solanaRpcRead$(
            (abortSignal) => rpc.getLatestBlockhash({ commitment: 'confirmed' }).send({ abortSignal }),
            'Failed to read the latest blockhash.'
        )
    ).pipe(
        switchMap(({ value: blockhash }) => {
            const message = pipe(
                createTransactionMessage({ version: 0 }),
                (m) => setTransactionMessageFeePayerSigner(signer, m),
                (m) => setTransactionMessageLifetimeUsingBlockhash(blockhash, m),
                (m) => appendTransactionMessageInstructions(instructionsOf(instructions, signer), m)
            );
            const sent = sentWith(blockhash.lastValidBlockHeight);
            if (isTransactionSendingSigner(signer))
                return defer(() => signAndSendTransactionMessageWithSigners(message)).pipe(
                    map((signatureBytes) => sent(getBase58Decoder().decode(signatureBytes)))
                );
            return defer(() => signTransactionMessageWithSigners(message)).pipe(
                switchMap((transaction) =>
                    forSolana$(solana, subscriber, (rpc) =>
                        solanaRpcRead$(
                            (abortSignal) =>
                                rpc
                                    .sendTransaction(getBase64EncodedWireTransaction(transaction), {
                                        encoding: 'base64',
                                        preflightCommitment: 'confirmed',
                                    })
                                    .send({ abortSignal }),
                            'Failed to send the transaction.'
                        )
                    ).pipe(
                        map(() => sent(getSignatureFromTransaction(transaction))),
                        // Sent with no answer: it may have landed, so its receipt follows it.
                        catchError((error: unknown) =>
                            error instanceof ConnectionNotReadyError
                                ? of(sent(getSignatureFromTransaction(transaction)))
                                : throwError(() => error)
                        )
                    )
                )
            );
        }),
        catchError((error: unknown) => of<SendResult>({ failed: error }))
    );
}

/**
 * Starts a Solana transaction made for `instructions`, signed and fee-paid
 * by a signer of the app's own and sent on each send request
 * (`transactionOf`). It starts `ready`; a send request while
 * Solana's connection cannot take a call moves to `notReadyToSend`. Once
 * sent, its receipt machine follows it. A preflight simulation the program
 * fails is `refused`, with the program's error; the signer declining to sign
 * is `declined`; anything else is `sendFailed`.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param signer The app's signer, e.g. from `createKeyPairSignerFromBytes`; it signs every account at its address.
 * @param instructions The instructions, e.g. from the program's generated builders.
 * @param options The programs' error names, the commitment, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `stop()` (`withTransactionControls`).
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function createSolanaSignerTransactionMachine(
    connections: ChainConnections,
    signer: TransactionSigner,
    instructions: readonly Instruction[],
    options: SolanaTransactionMachineOptions = {}
) {
    const errorNames = options.errorNames ?? TOKEN_PROGRAM_ERROR_NAMES;
    // Refused here, when the machine is made, if the configuration cannot serve the support.
    checkTransportSupport(connections, 'calls', ['solana'], options.transportSupport ?? 'any');
    const gate = transactionTransitions<MadeFor>({
        usable$: solanaCallsUsable$(connections.solana),
        waitingOn: ['solana'],
        madeForOf: ({ instructions: madeFor }) => ({ instructions: madeFor }),
    });
    const started$ = new ReplaySubject<RunningMachineSet<typeof SolanaTransactionGraph.nodes, typeof SolanaTransactionGraph.edges>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    // One send per entry into `sending`, on this machine's turns.
    const sendResult$ = runOnceOnEntry$(
        currentNode$(started$),
        'sending',
        ({ instructions }): Observable<SendResult> =>
            running$.pipe(
                take(1),
                switchMap((machine) => sendSolanaTransaction$(connections.solana, machine, signer, instructions))
            )
    );
    // What each send that failed failed with.
    const sendFailure$ = sendResult$.pipe(
        filter(isFailed),
        map(({ failed }) => failed)
    );
    const machine = SolanaTransactionGraph.implement({
        ...gate.transitions,
        sent: {
            $: () => sendResult$.pipe(filter(isSent)),
            next: ({ answered }, _dest, { instructions }) => ({ instructions, ...answered }),
        },
        declined: {
            $: () => sendFailure$.pipe(filter(isDeclined)),
            next: (_declined, _dest, { instructions }) => ({ instructions }),
        },
        refused: {
            $: () => sendFailure$.pipe(filter(isRefused)),
            next: (failed, _dest, { instructions }) => ({
                instructions,
                ...refusalOf(failed.cause, instructions, errorNames),
                logs: [...(failed.context.logs ?? [])],
            }),
        },
        sendFailed: {
            $: () => sendFailure$.pipe(filter(isSendFailed)),
            next: (failed, _dest, { instructions }) => ({ instructions, error: messageOf(failed) }),
        },
    })
        .close()
        .start('ready', undefined, { ready: { instructions: instructionsToSendOf(instructions) } });
    started$.next(machine);
    running$.next(machine);
    return withTransactionControls(machine, gate, sent$(machine), ({ instructions: sent, signature, lastValidBlockHeight }) =>
        createSolanaTransactionReceiptMachine(connections, signatureOf(signature), lastValidBlockHeight, {
            ...options,
            instructions: sent,
        })
    );
}

/**
 * Starts a Solana transaction made for `instructions`, signed, fee-paid and
 * sent by the user's Solana wallet on each send request
 * (`transactionOf`). It starts `ready`; a send request while the
 * wallet is not ready moves to `notReadyToSend`. The wallet disconnecting
 * while it asks ends the send in `sendFailed`. Once sent, its receipt
 * machine follows it. A preflight simulation the program fails is `refused`,
 * with the program's error; the user declining to sign is `declined`;
 * anything else is `sendFailed`.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param instructions The instructions, e.g. from `mintCall$`; the wallet's account signs every account at its address.
 * @param options The programs' error names, the commitment, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `stop()` (`withTransactionControls`).
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function createSolanaWalletTransactionMachine(
    connections: ChainConnections,
    instructions: readonly Instruction[],
    options: SolanaTransactionMachineOptions = {}
) {
    const errorNames = options.errorNames ?? TOKEN_PROGRAM_ERROR_NAMES;
    // Refused here, when the machine is made, if the configuration cannot serve the support.
    checkTransportSupport(connections, 'calls', ['solana'], options.transportSupport ?? 'any');
    const walletUsable$ = solanaWalletUsable$(connections.solana);
    const gate = transactionTransitions<MadeFor>({
        usable$: walletUsable$,
        waitingOn: ['solana.wallet'],
        madeForOf: ({ instructions: madeFor }) => ({ instructions: madeFor }),
    });
    const started$ = new ReplaySubject<RunningMachineSet<typeof SolanaTransactionGraph.nodes, typeof SolanaTransactionGraph.edges>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    // One request to the wallet per entry into `sending`, on this machine's turns.
    const sendResult$ = runOnceOnEntry$(
        currentNode$(started$),
        'sending',
        ({ instructions }): Observable<SendResult> =>
            race(
                running$.pipe(
                    take(1),
                    switchMap((machine) =>
                        (connections.solana.wallet === undefined
                            ? throwError(() => new NoSolanaWalletConfiguredError())
                            : connections.solana.wallet.ready$(machine)
                        ).pipe(
                            take(1),
                            switchMap((signer) => sendSolanaTransaction$(connections.solana, machine, signer, instructions))
                        )
                    ),
                    // The wallet stopped being ready between the gate and the request.
                    catchError((error: unknown) => of<SendResult>({ failed: error }))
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
    const machine = SolanaTransactionGraph.implement({
        ...gate.transitions,
        sent: {
            $: () => sendResult$.pipe(filter(isSent)),
            next: ({ answered }, _dest, { instructions }) => ({ instructions, ...answered }),
        },
        declined: {
            $: () => sendFailure$.pipe(filter(isDeclined)),
            next: (_declined, _dest, { instructions }) => ({ instructions }),
        },
        refused: {
            $: () => sendFailure$.pipe(filter(isRefused)),
            next: (failed, _dest, { instructions }) => ({
                instructions,
                ...refusalOf(failed.cause, instructions, errorNames),
                logs: [...(failed.context.logs ?? [])],
            }),
        },
        sendFailed: {
            $: () => sendFailure$.pipe(filter(isSendFailed)),
            next: (failed, _dest, { instructions }) => ({ instructions, error: messageOf(failed) }),
        },
    })
        .close()
        .start('ready', undefined, { ready: { instructions: instructionsToSendOf(instructions) } });
    started$.next(machine);
    running$.next(machine);
    return withTransactionControls(machine, gate, sent$(machine), ({ instructions: sent, signature, lastValidBlockHeight }) =>
        createSolanaTransactionReceiptMachine(connections, signatureOf(signature), lastValidBlockHeight, {
            ...options,
            instructions: sent,
        })
    );
}

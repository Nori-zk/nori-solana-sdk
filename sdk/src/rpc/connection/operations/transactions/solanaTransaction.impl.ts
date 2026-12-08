import { type ResolveNodeData, type RunningMachine } from '@yaw-rx/ystate';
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
import { checkTransportSupport } from '../../../../proofRequest/connectedRead.js';
import { type ChainConnections } from '../../connections.js';
import { atNode, type RequestOutcome, type StartedMachine, stateOf$ } from '../../../../utils/machines.js';
import { messageOf } from '../../../../utils/messageOf.js';
import { requestErrorCode, USER_REJECTED_REQUEST } from '../../../eth/eip1193.js';
import {
    type ProgramErrorNames,
    type ProgramRefusal,
    refusalOf,
    TOKEN_PROGRAM_ERROR_NAMES,
} from '../../../solana/programErrors.js';
import { solanaRpcRead$ } from '../../../solana/solanaRpcRead.js';
import { ConnectionNotReadyError } from '../../connectionNotReady.js';
import { forSolana$, type Solana, solanaCallsUsable$, solanaWalletUsable$ } from '../../connections.js';
import {
    type InstructionToSend,
    instructionsToSendOf,
    SolanaTransactionGraph,
    type SolanaTransactionState,
} from './solanaTransaction.js';
import {
    createSolanaTransactionReceiptMachine,
    type SolanaTransactionReceiptMachineOptions,
} from './solanaTransactionReceipt.impl.js';
import { sendingTransitions, transactionTransitions, withTransactionControls } from './transactionOf.impl.js';

/** A sent Solana transaction: what `sent` holds. */
export type SentSolanaTransaction = ResolveNodeData<typeof SolanaTransactionGraph.nodes, 'sent'>;

/**
 * How a Solana transaction machine names a program's refusal, which
 * commitment its receipt waits for, and retries a failed read. The
 * transport support is for the reads following the sent transaction and
 * their signature trigger; the send goes through what sends it.
 */
export type SolanaTransactionMachineOptions = Omit<SolanaTransactionReceiptMachineOptions, 'instructions'>;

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

/** How one send ended: sent, with what `sent` holds; or why it was not. */
export type SolanaSendResult =
    | { outcome: 'sent'; sent: SentSolanaTransaction }
    | { outcome: 'declined' }
    | ({ outcome: 'refused'; logs: string[] } & ProgramRefusal)
    | { outcome: 'failed'; error: string };

/** How one send ended: the edge out of `sending` it takes, with that node's data. */
type SendOutcome = RequestOutcome<typeof SolanaTransactionGraph, 'sent' | 'declined' | 'refused' | 'failedToSend'>;

/** What a Solana transaction machine is made for, which each of its nodes holds. */
type MadeFor = { instructions: InstructionToSend[] };

/**
 * What `sent` holds, as the machine enters it.
 *
 * @param machine The running transaction machine.
 * @returns The sent transaction, once it is sent.
 */
const sent$ = (machine: StartedMachine<SolanaTransactionState>): Observable<SentSolanaTransaction> =>
    machine.state$.pipe(
        filter(atNode('sent')),
        map(({ data }) => data)
    );

/**
 * The edge out of `sending` a send's result takes, with that node's data.
 *
 * @param result How the send ended.
 * @param instructions The instructions it sent.
 * @returns The transition and its data.
 */
const sendOutcomeOf = (result: SolanaSendResult, instructions: InstructionToSend[]): SendOutcome => {
    if (result.outcome === 'sent') return { transition: 'sent', data: result.sent };
    if (result.outcome === 'declined') return { transition: 'declined', data: { instructions } };
    if (result.outcome === 'refused') {
        const { outcome: _refused, ...refusal } = result;
        return { transition: 'refused', data: { instructions, ...refusal } };
    }
    return { transition: 'sendFailed', data: { instructions, error: result.error } };
};

/**
 * Sends one Solana transaction, once: its instructions with a recent
 * blockhash, signed and fee-paid by `signer`. A signer that sends (a
 * wallet) sends it itself; any other signs it, and it is sent through
 * Solana's connection. A preflight simulation the program fails is
 * `refused`, with the program's error; the signer or the user declining to
 * sign is `declined`; a signed transaction whose send got no answer is
 * `sent`, as it may have landed, and its receipt tells; anything else is
 * `failed`.
 *
 * @param solana The Solana chain.
 * @param subscriber The machine sending it, whose turns its requests take.
 * @param signer The signer that pays the fee and signs.
 * @param instructions The instructions.
 * @param errorNames The programs' custom error names.
 * @returns How the send ended, once.
 */
export function sendSolanaTransaction$(
    solana: Solana,
    subscriber: RunningMachine,
    signer: TransactionSigner,
    instructions: InstructionToSend[],
    errorNames: ProgramErrorNames
): Observable<SolanaSendResult> {
    const sentWith =
        (lastValidBlockHeight: bigint) =>
        (signature: string): SolanaSendResult => ({
            outcome: 'sent',
            sent: { instructions, signature, lastValidBlockHeight: Number(lastValidBlockHeight) },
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
        catchError((error: unknown) => of(sendResultOf(error, instructions, errorNames)))
    );
}

/**
 * Why a send did not send: the signer or the user declined, the program
 * refused it in preflight, or it failed.
 *
 * @param error What the send raised.
 * @param instructions The transaction's instructions.
 * @param errorNames The programs' custom error names.
 * @returns How the send ended.
 */
function sendResultOf(error: unknown, instructions: InstructionToSend[], errorNames: ProgramErrorNames): SolanaSendResult {
    if (requestErrorCode(error) === USER_REJECTED_REQUEST) return { outcome: 'declined' };
    if (isSolanaError(error, SOLANA_ERROR__JSON_RPC__SERVER_ERROR_SEND_TRANSACTION_PREFLIGHT_FAILURE))
        return {
            outcome: 'refused',
            ...refusalOf(error.cause, instructions, errorNames),
            logs: [...(error.context.logs ?? [])],
        };
    return { outcome: 'failed', error: messageOf(error) };
}

/**
 * Starts a Solana transaction made for `instructions`, signed and fee-paid
 * by a signer of the app's own and sent on each send request
 * (`transactionOf`). It starts `ready`; a send request while
 * Solana's connection cannot take a call moves to `notReadyToSend`. Once
 * sent, its receipt machine follows it.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param signer The app's signer, e.g. from `createKeyPairSignerFromBytes`; it signs every account at its address.
 * @param instructions The instructions, e.g. from the program's generated builders.
 * @param options The programs' error names, the commitment, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `close()` (`withTransactionControls`).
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
    const started$ = new ReplaySubject<StartedMachine<SolanaTransactionState>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    // The send, on this machine's turns.
    const sending = sendingTransitions(
        stateOf$(started$),
        ({ instructions }: ResolveNodeData<typeof SolanaTransactionGraph.nodes, 'sending'>): Observable<SendOutcome> =>
            running$.pipe(
                take(1),
                switchMap((machine) => sendSolanaTransaction$(connections.solana, machine, signer, instructions, errorNames)),
                map((result) => sendOutcomeOf(result, instructions))
            )
    );
    const machine = SolanaTransactionGraph.implement({ ...gate.transitions, ...sending })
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
 * machine follows it.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param instructions The instructions, e.g. from `mintCall$`; the wallet's account signs every account at its address.
 * @param options The programs' error names, the commitment, the read backoff and the transport support.
 * @returns The running machine, with `send()`, `dismiss()`, `receipt$` and `close()` (`withTransactionControls`).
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
    const started$ = new ReplaySubject<StartedMachine<SolanaTransactionState>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    // The request to the wallet, on this machine's turns.
    const sending = sendingTransitions(
        stateOf$(started$),
        ({ instructions }: ResolveNodeData<typeof SolanaTransactionGraph.nodes, 'sending'>): Observable<SendOutcome> =>
            race(
                running$.pipe(
                    take(1),
                    switchMap((machine) =>
                        connections.solana.wallet.ready$(machine).pipe(
                            take(1),
                            switchMap((signer) => sendSolanaTransaction$(connections.solana, machine, signer, instructions, errorNames))
                        )
                    ),
                    // The wallet stopped being ready between the gate and the request.
                    catchError((error: unknown) => of<SolanaSendResult>({ outcome: 'failed', error: messageOf(error) }))
                ),
                // A wallet that disconnects while it asks never answers.
                walletUsable$.pipe(
                    filter((usable) => !usable),
                    take(1),
                    map((): SolanaSendResult => ({
                        outcome: 'failed',
                        error: 'The wallet disconnected before the transaction was sent.',
                    }))
                )
            ).pipe(map((result) => sendOutcomeOf(result, instructions)))
    );
    const machine = SolanaTransactionGraph.implement({ ...gate.transitions, ...sending })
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

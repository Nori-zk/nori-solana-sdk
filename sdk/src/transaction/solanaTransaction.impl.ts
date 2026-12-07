import { type ResolveNodeData, type RunningMachine } from '@yaw-rx/ystate';
import {
    address,
    appendTransactionMessageInstructions,
    type Commitment,
    createTransactionMessage,
    getBase58Decoder,
    getBase64EncodedWireTransaction,
    getBase64Encoder,
    getSignatureFromTransaction,
    getSolanaErrorFromTransactionError,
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
    SOLANA_ERROR__INSTRUCTION_ERROR__CUSTOM,
    SOLANA_ERROR__JSON_RPC__SERVER_ERROR_SEND_TRANSACTION_PREFLIGHT_FAILURE,
    type TransactionSigner,
} from '@solana/kit';
import { catchError, defer, map, type Observable, of, switchMap, throwError } from 'rxjs';
import { TOKEN_PROGRAM_ADDRESS } from '../program/programs/token.js';
import * as tokenErrors from '../program/errors/token.js';
import { checkTransportSupport, type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { ConnectionNotReadyError } from '../rpc/connection/connectionNotReady.js';
import { forSolana$, type Solana } from '../rpc/connection/connections.js';
import { type ReadRetryBackoff } from '../rpc/connection/operations/readThroughConnections.impl.js';
import { requestErrorCode, USER_REJECTED_REQUEST } from '../rpc/eth/eip1193.js';
import { expired, reached } from '../rpc/solana/signatureStatus.js';
import { solanaRpcRead$ } from '../rpc/solana/solanaRpcRead.js';
import { messageOf } from '../utils/messageOf.js';
import { type SignatureStatusState } from './signatureStatus.js';
import { createSignatureStatusMachine } from './signatureStatus.impl.js';
import { type InstructionToSend, type sentSolanaTransactionOf } from './solanaTransaction.js';

/** A sent transaction while it is followed on the chain: what `pending` holds. */
export type SentSolanaTransaction = ResolveNodeData<ReturnType<typeof sentSolanaTransactionOf<'sending'>>['nodes'], 'pending'>;

/** A program's custom error names by error code, for each program by address. */
export type ProgramErrorNames = Record<string, Record<number, string>>;

/**
 * The custom error names of a program, from its generated client's error
 * constants: each constant named `<prefix><NAME>` gives `NAME` to its code.
 *
 * @param programAddress The program.
 * @param errors The generated errors module, e.g. `import * as errors from '…/errors/token.js'`.
 * @param prefix The constants' prefix, e.g. `TOKEN_ERROR__`.
 * @returns The program's error names.
 */
export const programErrorNamesOf = (
    programAddress: string,
    errors: Record<string, unknown>,
    prefix: string
): ProgramErrorNames => ({
    [programAddress]: Object.fromEntries(
        Object.entries(errors).flatMap(([constant, code]) =>
            constant.startsWith(prefix) && typeof code === 'number' ? [[code, constant.slice(prefix.length)]] : []
        )
    ),
});

/** The Nori program's custom error names (`ZERO_MINT_AMOUNT`, …). */
export const TOKEN_PROGRAM_ERROR_NAMES: ProgramErrorNames = programErrorNamesOf(
    TOKEN_PROGRAM_ADDRESS,
    tokenErrors,
    'TOKEN_ERROR__'
);

/** How a Solana transaction machine names a program's refusal, which commitment it waits for, and retries a failed read. */
export interface SolanaTransactionMachineOptions {
    /** The programs' custom error names (default: the Nori program's). */
    errorNames?: ProgramErrorNames;
    /** The commitment the transaction is followed to (default: `finalized`). */
    commitment?: Commitment;
    /** How long a failed read waits before reading again. */
    backoff?: ReadRetryBackoff;
    /**
     * Which transports the reads following the sent transaction and their
     * signature trigger may go through, and which first (default: any
     * transport). The send goes through what sends it.
     */
    transportSupport?: ApiMethodTransportSupport;
}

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

/** Whether a value is an object whose fields can be read. */
const isRecord = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null;

/** A program's refusal of one instruction: the program, its custom error code and name when it gave one. */
type ProgramRefusal = { programAddress: string; errorCode: number | undefined; errorName: string };

/**
 * The program that failed a transaction, and its error.
 *
 * @param error The transaction's error, as kit raises it.
 * @param instructions The transaction's instructions.
 * @param errorNames The programs' custom error names.
 * @returns The program, its error code when custom, and the error's name or message.
 */
const refusalOf = (error: unknown, instructions: InstructionToSend[], errorNames: ProgramErrorNames): ProgramRefusal => {
    if (!isSolanaError(error, SOLANA_ERROR__INSTRUCTION_ERROR__CUSTOM))
        return { programAddress: '', errorCode: undefined, errorName: messageOf(error) };
    const { code, index } = error.context;
    const programAddress = instructions[index]?.programAddress ?? '';
    return { programAddress, errorCode: code, errorName: errorNames[programAddress]?.[code] ?? `custom error ${code}` };
};

/**
 * How a Solana transaction is followed once sent, for `startTransactionMachine`:
 * by a signature status machine for its signature, at `commitment`, which
 * ends it `confirmed` or `reverted` once its status reaches the commitment,
 * or `expired` once it can no longer land.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param options The error names, the commitment, the read backoff and the transport support.
 * @returns `follow` and `endings` for `startTransactionMachine`.
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function solanaTransactionFollowing(connections: ProofRequestConnections, options: SolanaTransactionMachineOptions) {
    const { errorNames = TOKEN_PROGRAM_ERROR_NAMES, commitment = 'finalized', backoff, transportSupport = 'any' } = options;
    // Refused here, when the machine is made, if the configuration cannot serve the support.
    checkTransportSupport(connections, 'calls', ['solana'], transportSupport);
    /** The status the signature status machine holds, once it read one. */
    const readOf = (state: SignatureStatusState) => (state.node === 'current' ? state.data : undefined);
    /** The status once it reached the commitment. */
    const landedOf = (state: SignatureStatusState) => {
        const status = readOf(state)?.status;
        return status !== undefined && reached(status, commitment) ? status : undefined;
    };
    return {
        follow: ({ signature, lastValidBlockHeight }: SentSolanaTransaction) =>
            createSignatureStatusMachine(connections, signatureOf(signature), commitment, lastValidBlockHeight, backoff, transportSupport),
        endings: {
            confirmed: (state: SignatureStatusState, { instructions, signature }: SentSolanaTransaction) => {
                const status = landedOf(state);
                return status !== undefined && status.err === null ? { instructions, signature, status } : undefined;
            },
            reverted: (state: SignatureStatusState, { instructions, signature }: SentSolanaTransaction) => {
                const status = landedOf(state);
                if (status === undefined || status.err === null) return undefined;
                const { err } = status;
                const error = typeof err === 'string' || isRecord(err) ? getSolanaErrorFromTransactionError(err) : err;
                return { instructions, signature, status, errorName: refusalOf(error, instructions, errorNames).errorName };
            },
            expired: (state: SignatureStatusState, { instructions, signature, lastValidBlockHeight }: SentSolanaTransaction) => {
                const read = readOf(state);
                return read !== undefined && expired(read)
                    ? { instructions, signature, lastValidBlockHeight, blockHeight: read.blockHeight ?? 0 }
                    : undefined;
            },
        },
        errorNames,
    };
}

/** How one send ended: sent, with what `pending` holds; or why it was not. */
export type SolanaSendResult =
    | { outcome: 'sent'; sent: SentSolanaTransaction }
    | { outcome: 'declined' }
    | ({ outcome: 'refused'; logs: string[] } & ProgramRefusal)
    | { outcome: 'failed'; error: string };

/**
 * Sends one Solana transaction, once: its instructions with a recent
 * blockhash, signed and fee-paid by `signer`. A signer that sends (a
 * wallet) sends it itself; any other signs it, and it is sent through
 * Solana's connection. A preflight simulation the program fails is
 * `refused`, with the program's error; the user saying no in their wallet
 * is `declined`; a signed transaction whose send got no answer is `sent`,
 * as it may have landed, and following it tells; anything else is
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
                        // Sent with no answer: it may have landed, so it is followed.
                        catchError((error: unknown) =>
                            error instanceof ConnectionNotReadyError
                                ? of(sent(getSignatureFromTransaction(transaction)))
                                : throwError(() => error)
                        )
                    )
                )
            );
        }),
        catchError((error: unknown) => of(sendOutcomeOf(error, instructions, errorNames)))
    );
}

/**
 * Why a send did not send: the user declined, the program refused it in
 * preflight, or it failed.
 *
 * @param error What the send raised.
 * @param instructions The transaction's instructions.
 * @param errorNames The programs' custom error names.
 * @returns The outcome.
 */
function sendOutcomeOf(error: unknown, instructions: InstructionToSend[], errorNames: ProgramErrorNames): SolanaSendResult {
    if (requestErrorCode(error) === USER_REJECTED_REQUEST) return { outcome: 'declined' };
    if (isSolanaError(error, SOLANA_ERROR__JSON_RPC__SERVER_ERROR_SEND_TRANSACTION_PREFLIGHT_FAILURE))
        return {
            outcome: 'refused',
            ...refusalOf(error.cause, instructions, errorNames),
            logs: [...(error.context.logs ?? [])],
        };
    return { outcome: 'failed', error: messageOf(error) };
}

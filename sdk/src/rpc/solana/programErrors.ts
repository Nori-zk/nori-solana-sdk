import { getSolanaErrorFromTransactionError, isSolanaError, SOLANA_ERROR__INSTRUCTION_ERROR__CUSTOM } from '@solana/kit';
import * as tokenErrors from '../../program/errors/token.js';
import { TOKEN_PROGRAM_ADDRESS } from '../../program/programs/token.js';
import { messageOf } from '../../utils/messageOf.js';
import { type SolanaSignatureStatus } from './signatureStatus.js';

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

/** A program's refusal of one instruction: the program, its custom error code and name when it gave one. */
export type ProgramRefusal = { programAddress: string; errorCode: number | undefined; errorName: string };

/** Whether a value is an object whose fields can be read. */
const isRecord = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null;

/**
 * The program that failed a transaction, and its error.
 *
 * @param error The transaction's error, as kit raises it.
 * @param instructions The transaction's instructions, by the program each calls.
 * @param errorNames The programs' custom error names.
 * @returns The program, its error code when custom, and the error's name or message.
 */
export const refusalOf = (
    error: unknown,
    instructions: { programAddress: string }[],
    errorNames: ProgramErrorNames
): ProgramRefusal => {
    if (!isSolanaError(error, SOLANA_ERROR__INSTRUCTION_ERROR__CUSTOM))
        return { programAddress: '', errorCode: undefined, errorName: messageOf(error) };
    const { code, index } = error.context;
    const programAddress = instructions[index]?.programAddress ?? '';
    return { programAddress, errorCode: code, errorName: errorNames[programAddress]?.[code] ?? `custom error ${code}` };
};

/**
 * The name of the error a landed transaction failed with, as its status
 * gives it.
 *
 * @param err The status's error.
 * @param instructions The transaction's instructions, by the program each calls; without them, a custom error is
 *   named by its code.
 * @param errorNames The programs' custom error names.
 * @returns The error's name or message.
 */
export const revertedErrorNameOf = (
    err: SolanaSignatureStatus['err'],
    instructions: { programAddress: string }[],
    errorNames: ProgramErrorNames
): string => {
    const error = typeof err === 'string' || isRecord(err) ? getSolanaErrorFromTransactionError(err) : err;
    return refusalOf(error, instructions, errorNames).errorName;
};

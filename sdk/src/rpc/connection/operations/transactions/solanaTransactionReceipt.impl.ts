import { type Commitment, type Signature } from '@solana/kit';
import { filter } from 'rxjs';
import { type ChainConnections } from '../../connections.js';
import { type ProgramErrorNames, revertedErrorNameOf, TOKEN_PROGRAM_ERROR_NAMES } from '../../../solana/programErrors.js';
import { expired, reached, type SolanaSignatureStatus } from '../../../solana/signatureStatus.js';
import { type ApiMethodTransportSupport } from '../../apiMethodTransportSupport.js';
import { type ReadRetryBackoff, readMachineValues$ } from '../readThroughConnections.impl.js';
import { createSignatureStatusMachine } from './signatureStatus.impl.js';
import { SolanaTransactionReceiptGraph } from './solanaTransactionReceipt.js';

/** How a Solana receipt machine names a program's error, which commitment it waits for, and retries a failed read. */
export interface SolanaTransactionReceiptMachineOptions {
    /** The instructions it was sent with, by the program each calls, to name a program's error by its program. */
    instructions?: { programAddress: string }[];
    /** The programs' custom error names (default: the Nori program's). */
    errorNames?: ProgramErrorNames;
    /** The commitment the transaction is followed to (default: `finalized`). */
    commitment?: Commitment;
    /** How long a failed read waits before reading again. */
    backoff?: ReadRetryBackoff;
    /**
     * Which transports the reads following the transaction and their
     * signature trigger may go through, and which first (default: any
     * transport).
     */
    transportSupport?: ApiMethodTransportSupport;
}

/**
 * Starts following what happens to a sent Solana transaction, from
 * `pending`. It owns a signature status machine for the transaction, and
 * each status that machine reads moves it: to `confirmed` or `reverted` once
 * it reaches `commitment`, or `expired` once it can no longer land.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param signature The transaction's signature.
 * @param lastValidBlockHeight The block height after which its blockhash no longer lands, if known; without it, it
 *   never expires.
 * @param options The instructions and error names, the commitment, the read backoff and the transport support.
 * @returns The running machine. Its controls and members:
 *   - `readMachine`: the signature status machine reading it; its state shows each read, its waits for the
 *     connection and its failures.
 *   - `retry()`: reads it again now, without waiting, while the read machine failed.
 *   - `stop()`: stops the machine and its read machine.
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function createSolanaTransactionReceiptMachine(
    connections: ChainConnections,
    signature: Signature,
    lastValidBlockHeight?: number,
    options: SolanaTransactionReceiptMachineOptions = {}
) {
    const {
        instructions = [],
        errorNames = TOKEN_PROGRAM_ERROR_NAMES,
        commitment = 'finalized',
        backoff,
        transportSupport = 'any',
    } = options;
    const readMachine = createSignatureStatusMachine(
        connections,
        signature,
        commitment,
        lastValidBlockHeight,
        backoff,
        transportSupport
    );
    const reads$ = readMachineValues$(readMachine);
    /** Whether a read status reached the commitment. */
    const landed = (status: SolanaSignatureStatus | undefined) => status !== undefined && reached(status, commitment);

    const machine = SolanaTransactionReceiptGraph.implement({
        confirmed: {
            $: () => reads$.pipe(filter(({ status }) => landed(status) && status.err === null)),
            next: ({ signature, status }) => ({ signature, status }),
        },
        reverted: {
            $: () => reads$.pipe(filter(({ status }) => landed(status) && status.err !== null)),
            next: ({ signature, status }) => ({
                signature,
                status,
                errorName: revertedErrorNameOf(status.err, instructions, errorNames),
            }),
        },
        expired: {
            $: () => reads$.pipe(filter((read) => expired(read))),
            next: ({ signature, lastValidBlockHeight, blockHeight }) => ({
                signature,
                lastValidBlockHeight: lastValidBlockHeight ?? 0,
                blockHeight: blockHeight ?? 0,
            }),
        },
    })
        .close()
        .start('pending', undefined, { pending: { signature, lastValidBlockHeight } });

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = machine;
    return Object.assign(machine, {
        readMachine,
        retry: () => readMachine.retry(),
        stop: () => {
            stop();
            readMachine.stop();
        },
    });
}

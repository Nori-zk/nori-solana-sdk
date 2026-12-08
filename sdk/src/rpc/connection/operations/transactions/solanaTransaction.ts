import { define, type StateUnion } from '@yaw-rx/ystate';
import { getBase64Decoder, type Instruction } from '@solana/kit';
import { type RpcConnection } from '../../../../proofRequest/connectedRead.js';

/**
 * One instruction of a Solana transaction to send, as the machine's state
 * shows it: the program it calls, its accounts with their roles
 * (`AccountRole`), and its data in base64.
 */
export type InstructionToSend = {
    programAddress: string;
    accounts: { address: string; role: number }[];
    data: string;
};

/**
 * The instructions a Solana transaction machine is made for, as its state
 * shows them.
 *
 * @param instructions The instructions, e.g. from the program's generated builders.
 * @returns The instructions to send.
 */
export const instructionsToSendOf = (instructions: readonly Instruction[]): InstructionToSend[] =>
    instructions.map(({ programAddress, accounts = [], data = new Uint8Array() }) => ({
        programAddress,
        accounts: accounts.map(({ address, role }) => ({ address, role })),
        data: getBase64Decoder().decode(data),
    }));

/** The default the graph's nodes are typed by. */
const noInstructions: InstructionToSend[] = [];

/**
 * One Solana transaction, made for its instructions and sent only on a send
 * request, signed and fee-paid by a signer of the app's own or by the user's
 * Solana wallet. What happens to it once sent is its receipt
 * (`SolanaTransactionReceiptGraph`).
 *
 * - `ready` holds the instructions until a send request. The request is
 *   gated on what sends it (Solana's connection for a signer, or the
 *   wallet): usable, it moves to `sending`; not usable, to `notReadyToSend`,
 *   naming what it waits on in `waitingOn`. That node goes back to `ready`
 *   once it is usable, or on `dismiss`; it never sends by itself.
 * - `sending`: reads a recent blockhash, and the signer or the wallet signs
 *   the transaction and sends it; one send per entry. Its outcomes: `sent`
 *   with the transaction's signature and `lastValidBlockHeight` (a send that
 *   got no answer too, as it may have landed); the signer or the user
 *   declined to sign, to `declined`; the cluster's preflight simulation
 *   failed it, to `refused` with the program that refused it
 *   (`programAddress`), its custom error code and name when it gave one
 *   (`errorCode`, `errorName`) and the simulation's `logs`; any other
 *   failure (the wallet disconnecting while it asks among them), to
 *   `sendFailed` with the error.
 * - `declined`, `refused` and `sendFailed` accept a send request again,
 *   through the same gate.
 * - `sent` is terminal: the receipt machine following it is then on the
 *   machine (`receipt$`).
 */
export const SolanaTransactionGraph = define({
    nodes: {
        ready: { instructions: noInstructions },
        notReadyToSend: { instructions: noInstructions, waitingOn: [] as RpcConnection[] },
        sending: { instructions: noInstructions },
        declined: { instructions: noInstructions },
        refused: {
            instructions: noInstructions,
            programAddress: '',
            errorCode: undefined as number | undefined,
            errorName: '',
            logs: [] as string[],
        },
        sendFailed: { instructions: noInstructions, error: '' },
        sent: { instructions: noInstructions, signature: '', lastValidBlockHeight: 0 },
    },
    edges: {
        sendRequested: { from: 'ready', to: 'sending', on: 'send.next' },
        notReadyWhenRequested: { from: 'ready', to: 'notReadyToSend', on: 'send.error' },
        readyToSend: { from: 'notReadyToSend', to: 'ready', on: 'readyToSend.next' },
        dismissed: { from: 'notReadyToSend', to: 'ready', on: 'dismiss.next' },
        sent: { from: 'sending', to: 'sent', on: 'sent.next' },
        declined: { from: 'sending', to: 'declined', on: 'declined.next' },
        programRefused: { from: 'sending', to: 'refused', on: 'refused.next' },
        failedToSend: { from: 'sending', to: 'sendFailed', on: 'sendFailed.next' },
        sendAgainAfterDecline: { from: 'declined', to: 'sending', on: 'send.next' },
        notReadyAfterDecline: { from: 'declined', to: 'notReadyToSend', on: 'send.error' },
        sendAgainAfterRefusal: { from: 'refused', to: 'sending', on: 'send.next' },
        notReadyAfterRefusal: { from: 'refused', to: 'notReadyToSend', on: 'send.error' },
        sendAgainAfterFailure: { from: 'sendFailed', to: 'sending', on: 'send.next' },
        notReadyAfterFailure: { from: 'sendFailed', to: 'notReadyToSend', on: 'send.error' },
    },
});

/** The Solana transaction's state: a node of the graph and its data. */
export type SolanaTransactionState = StateUnion<typeof SolanaTransactionGraph.nodes>;

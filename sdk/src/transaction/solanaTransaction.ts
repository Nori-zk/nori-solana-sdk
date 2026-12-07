import { getBase64Decoder, type Instruction } from '@solana/kit';
import { type SolanaSignatureStatus } from '../rpc/solana/signatureStatus.js';
import { transactionOf } from './transaction.js';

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

/** The defaults the graph's nodes are typed by. */
const noInstructions: InstructionToSend[] = [];
const noStatus: SolanaSignatureStatus = { slot: 0, confirmationStatus: null, err: null };

/**
 * One Solana transaction (`transactionOf`), made for its instructions; its
 * signer pays the fee. Every Solana transaction machine spreads these nodes
 * and edges and adds its own sending node (the node that signs and sends
 * it, named by the machine) and that node's outcomes.
 *
 * - `refused`: the cluster's preflight simulation failed it: the program
 *   that refused it (`programAddress`), its custom error code and name when
 *   it gave one (`errorCode`, `errorName`), and the simulation's `logs`.
 * - `pending`: sent, with its `signature` and `lastValidBlockHeight`, and
 *   followed by a signature status machine (`SignatureStatusGraph`).
 * - It ends `confirmed` once it reaches the commitment and succeeded;
 *   `reverted` once it reaches it and failed, with the program error's name
 *   when it gave one (`errorName`); or `expired` once the finalized block
 *   height passed its `lastValidBlockHeight` while the cluster never knew
 *   it, so it never will land. `expired` accepts a send request again: a
 *   new blockhash makes it a new transaction, and the expired one cannot
 *   land, so only one of the two can.
 *
 * @param sending The machine's node that signs and sends the transaction.
 * @returns The nodes and edges.
 */
export const sentSolanaTransactionOf = <TSending extends string>(sending: TSending) => {
    const landed = { instructions: noInstructions, signature: '', status: noStatus };
    return transactionOf({
        sending,
        madeFor: { instructions: noInstructions },
        refusal: { programAddress: '', errorCode: undefined as number | undefined, errorName: '', logs: [] as string[] },
        sent: { signature: '', lastValidBlockHeight: 0 },
        endings: {
            confirmed: { ...landed },
            reverted: { ...landed, errorName: '' },
            expired: { instructions: noInstructions, signature: '', lastValidBlockHeight: 0, blockHeight: 0 },
        },
        resendFrom: ['expired'],
    });
};

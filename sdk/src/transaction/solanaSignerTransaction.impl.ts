import { type ResolveNodeData } from '@yaw-rx/ystate';
import { type Instruction, type TransactionSigner } from '@solana/kit';
import { map, type Observable, switchMap, take } from 'rxjs';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { solanaCallsUsable$ } from '../rpc/connection/connections.js';
import { type RequestOutcome, requestOutcomes } from '../utils/machines.js';
import { SolanaSignerTransactionGraph } from './solanaSignerTransaction.js';
import { instructionsToSendOf } from './solanaTransaction.js';
import { sendSolanaTransaction$, solanaTransactionFollowing, type SolanaTransactionMachineOptions } from './solanaTransaction.impl.js';
import { startTransactionMachine } from './transaction.impl.js';

/** How one send ended: the edge out of `sending` it takes, with that node's data. */
type SendOutcome = RequestOutcome<typeof SolanaSignerTransactionGraph, 'sent' | 'programRefused' | 'failedToSend'>;

/**
 * Starts a Solana transaction made for `instructions`, signed and fee-paid
 * by a signer of the app's own and sent on each send request, then followed
 * until it ends (`startTransactionMachine`). It starts `ready`; a send
 * request while Solana's connection cannot take a call moves to
 * `notReadyToSend`.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param signer The app's signer, e.g. from `createKeyPairSignerFromBytes`; it signs every account at its address.
 * @param instructions The instructions, e.g. from the program's generated builders.
 * @param options The programs' error names, the commitment, the read backoff and the transport support.
 * @returns The running machine. Its controls and members:
 *   - `send()`: sends it, from `ready`, `refused`, `sendFailed` or `expired`.
 *   - `dismiss()`: leaves `notReadyToSend` for `ready` without sending.
 *   - `following$`: the signature status machine following it while it is `pending`.
 *   - `close()`: stops the machine.
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function createSolanaSignerTransactionMachine(
    connections: ProofRequestConnections,
    signer: TransactionSigner,
    instructions: readonly Instruction[],
    options: SolanaTransactionMachineOptions = {}
) {
    const { follow, endings, errorNames } = solanaTransactionFollowing(connections, options);
    return startTransactionMachine(SolanaSignerTransactionGraph, {
        ready: { instructions: instructionsToSendOf(instructions) },
        usable$: solanaCallsUsable$(connections.solana),
        waitingOn: ['solana'],
        follow,
        endings,
        ownTransitions: (state$, started$) => {
            // One send per entry into `sending`, on this machine's turns.
            const taking = requestOutcomes(
                state$,
                'sending',
                ({ instructions }: ResolveNodeData<typeof SolanaSignerTransactionGraph.nodes, 'sending'>): Observable<SendOutcome> =>
                    started$.pipe(
                        take(1),
                        switchMap((machine) =>
                            sendSolanaTransaction$(connections.solana, machine, signer, instructions, errorNames)
                        )
                    ).pipe(
                        map((result): SendOutcome => {
                            if (result.outcome === 'sent') return { transition: 'sent', data: result.sent };
                            if (result.outcome === 'refused') {
                                const { outcome: _refused, ...refusal } = result;
                                return { transition: 'refused', data: { instructions, ...refusal } };
                            }
                            return {
                                transition: 'sendFailed',
                                data: {
                                    instructions,
                                    error: result.outcome === 'failed' ? result.error : 'The signer declined to sign.',
                                },
                            };
                        })
                    )
            );
            const enter = <TData>(data: TData) => data;
            return {
                sent: { $: () => taking('sent'), next: enter },
                refused: { $: () => taking('refused'), next: enter },
                sendFailed: { $: () => taking('sendFailed'), next: enter },
            };
        },
    });
}

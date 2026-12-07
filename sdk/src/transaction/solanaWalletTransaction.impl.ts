import { type ResolveNodeData } from '@yaw-rx/ystate';
import { type Instruction } from '@solana/kit';
import { catchError, filter, map, type Observable, of, switchMap, take } from 'rxjs';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { solanaWalletUsable$ } from '../rpc/connection/connections.js';
import { messageOf } from '../utils/messageOf.js';
import { type RequestOutcome, requestOutcomes } from '../utils/machines.js';
import { instructionsToSendOf, type InstructionToSend } from './solanaTransaction.js';
import { sendSolanaTransaction$, solanaTransactionFollowing, type SolanaTransactionMachineOptions } from './solanaTransaction.impl.js';
import { SolanaWalletTransactionGraph } from './solanaWalletTransaction.js';
import { startTransactionMachine } from './transaction.impl.js';

/** How one request to the wallet ended: the edge out of `askingToSign` it takes, with that node's data. */
type SendOutcome = RequestOutcome<
    typeof SolanaWalletTransactionGraph,
    'sent' | 'userDeclined' | 'programRefused' | 'walletRefused'
>;

/**
 * Starts a Solana transaction made for `instructions`, signed, fee-paid and
 * sent by the user's Solana wallet on each send request, then followed until
 * it ends (`startTransactionMachine`). It starts `ready`; a send request
 * while the wallet is not ready moves to `notReadyToSend`.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param instructions The instructions, e.g. from `mintCall$`; the wallet's account signs every account at its address.
 * @param options The programs' error names, the commitment, the read backoff and the transport support.
 * @returns The running machine. Its controls and members:
 *   - `send()`: asks the wallet to send it, from `ready`, `declined`, `refused`, `sendFailed` or `expired`.
 *   - `dismiss()`: leaves `notReadyToSend` for `ready` without sending.
 *   - `following$`: the signature status machine following it while it is `pending`.
 *   - `close()`: stops the machine.
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function createSolanaWalletTransactionMachine(
    connections: ProofRequestConnections,
    instructions: readonly Instruction[],
    options: SolanaTransactionMachineOptions = {}
) {
    const { follow, endings, errorNames } = solanaTransactionFollowing(connections, options);
    const walletUsable$ = solanaWalletUsable$(connections.solana);
    return startTransactionMachine(SolanaWalletTransactionGraph, {
        ready: { instructions: instructionsToSendOf(instructions) },
        usable$: walletUsable$,
        waitingOn: ['solana.wallet'],
        follow,
        endings,
        ownTransitions: (state$, started$) => {
            // One request to the wallet per entry into `askingToSign`, on this machine's turns.
            const taking = requestOutcomes(
                state$,
                'askingToSign',
                ({ instructions }: ResolveNodeData<typeof SolanaWalletTransactionGraph.nodes, 'askingToSign'>): Observable<SendOutcome> =>
                    started$.pipe(
                        take(1),
                        switchMap((machine) =>
                            connections.solana.wallet.ready$(machine).pipe(
                                take(1),
                                switchMap((signer) =>
                                    sendSolanaTransaction$(connections.solana, machine, signer, instructions, errorNames)
                                )
                            )
                        ),
                        map((result): SendOutcome => {
                            if (result.outcome === 'sent') return { transition: 'sent', data: result.sent };
                            if (result.outcome === 'declined') return { transition: 'declined', data: { instructions } };
                            if (result.outcome === 'refused') {
                                const { outcome: _refused, ...refusal } = result;
                                return { transition: 'refused', data: { instructions, ...refusal } };
                            }
                            return { transition: 'sendFailed', data: { instructions, error: result.error } };
                        }),
                        // The wallet stopped being ready between the gate and the request.
                        catchError((error: unknown) =>
                            of<SendOutcome>({ transition: 'sendFailed', data: { instructions, error: messageOf(error) } })
                        )
                    )
            );
            const enter = <TData>(data: TData) => data;
            return {
                sent: { $: () => taking('sent'), next: enter },
                declined: { $: () => taking('declined'), next: enter },
                refused: { $: () => taking('refused'), next: enter },
                sendFailed: { $: () => taking('sendFailed'), next: enter },
                walletLost: {
                    $: () => walletUsable$.pipe(filter((usable) => !usable)),
                    next: (_lost: unknown, _dest: unknown, { instructions }: { instructions: InstructionToSend[] }) => ({
                        instructions,
                        error: 'The wallet disconnected before the transaction was sent.',
                    }),
                },
            };
        },
    });
}

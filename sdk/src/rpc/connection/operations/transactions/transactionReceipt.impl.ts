import { filter } from 'rxjs';
import { type ProofRequestConnections } from '../../../../proofRequest/connectedRead.js';
import { DROPPED_AFTER_BLOCKS, dropped, replaced } from '../../../eth/transactionFollow.js';
import { type ApiMethodTransportSupport } from '../../apiMethodTransportSupport.js';
import { type ReadRetryBackoff, readMachineValues$ } from '../readThroughConnections.impl.js';
import { createTransactionFollowMachine } from './transactionFollow.impl.js';
import { TransactionReceiptGraph } from './transactionReceipt.js';

/** How an Ethereum receipt machine tells a drop, retries a failed read, and which transports its reads go through. */
export interface TransactionReceiptMachineOptions {
    /** Blocks the node may not know a sent transaction before it counts as dropped (default: 12). */
    droppedAfterBlocks?: number;
    /** How long a failed read waits before reading again. */
    backoff?: ReadRetryBackoff;
    /**
     * Which of Ethereum's transports the reads following the transaction and
     * their new-block trigger may go through, and which first (default: any
     * transport in the configurer's order).
     */
    transportSupport?: ApiMethodTransportSupport;
}

/**
 * Starts following what happens to a sent Ethereum transaction, from
 * `pending`. It owns a transaction follow machine for the transaction, and
 * each value that machine reads moves it: to `confirmed` or `reverted` once
 * mined, `replaced` once another transaction took its nonce, or `dropped`
 * once the node has not known it for `droppedAfterBlocks` blocks.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param transactionHash The transaction.
 * @param options The drop threshold, the read backoff and the transport support.
 * @returns The running machine. Its controls and members:
 *   - `readMachine`: the transaction follow machine reading it; its state shows each read, its waits for the
 *     connection and its failures.
 *   - `retry()`: reads it again now, without waiting, while the read machine failed.
 *   - `close()`: stops the machine and closes its read machine.
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function createTransactionReceiptMachine(
    connections: ProofRequestConnections,
    transactionHash: string,
    options: TransactionReceiptMachineOptions = {}
) {
    const { droppedAfterBlocks = DROPPED_AFTER_BLOCKS, backoff, transportSupport } = options;
    const readMachine = createTransactionFollowMachine(connections, transactionHash, backoff, transportSupport);
    const reads$ = readMachineValues$(readMachine);

    const machine = TransactionReceiptGraph.implement({
        confirmed: {
            $: () => reads$.pipe(filter(({ receipt }) => receipt !== undefined && receipt.status === 1)),
            next: ({ transactionHash, receipt }) => ({ transactionHash, receipt }),
        },
        reverted: {
            $: () => reads$.pipe(filter(({ receipt }) => receipt !== undefined && receipt.status !== 1)),
            next: ({ transactionHash, receipt }) => ({ transactionHash, receipt }),
        },
        replaced: {
            $: () => reads$.pipe(filter((read) => replaced(read))),
            next: ({ transactionHash }) => ({ transactionHash }),
        },
        dropped: {
            $: () => reads$.pipe(filter((read) => dropped(read, droppedAfterBlocks))),
            next: ({ transactionHash, from, nonce }) => ({ transactionHash, from, nonce }),
        },
    })
        .close()
        .start('pending', undefined, { pending: { transactionHash } });

    return Object.assign(machine, {
        readMachine,
        retry: () => readMachine.retry(),
        close: () => {
            machine.stop();
            readMachine.close();
        },
    });
}

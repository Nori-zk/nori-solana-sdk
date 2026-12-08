import { defaultIfEmpty, filter, map, type Observable, switchMap, takeUntil, withLatestFrom } from 'rxjs';
import { chainPositionEstimateOf$, type LiveChainClockState, positionAt } from '../../../../chains/chainClock.impl.js';
import { type ChainConnections } from '../../connections.js';
import { replaced } from '../../../eth/transactionFollow.js';
import { type ApiMethodTransportSupport } from '../../apiMethodTransportSupport.js';
import { type ReadRetryBackoff, readMachineValues$ } from '../readThroughConnections.impl.js';
import { createTransactionFollowMachine } from './transactionFollow.impl.js';
import { TransactionReceiptGraph } from './transactionReceipt.js';

/** How an Ethereum receipt machine retries a failed read, and which transports its reads go through. */
export interface TransactionReceiptMachineOptions {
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
 * How many blocks a sent transaction has been pending, as Ethereum's clock
 * estimates it, and whether the clock is `tracking` (`trusted`).
 */
export type BlocksPendingEstimate = { blocks: number; trusted: boolean };

/**
 * Starts following what happens to a sent Ethereum transaction, from
 * `pending`. It owns a transaction follow machine for the transaction, and
 * each value that machine reads moves it: to `confirmed` or `reverted` once
 * mined, or `replaced` once another transaction took its nonce.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines and clocks.
 * @param transactionHash The transaction.
 * @param options The read backoff and the transport support.
 * @returns The running machine. Its controls and members:
 *   - `readMachine`: the transaction follow machine reading it; its state shows each read, its waits for the
 *     connection and its failures.
 *   - `blocksPendingEstimate$`: while `pending`, how many blocks it has been pending since the machine started,
 *     at each new block. Nothing until Ethereum's clock has a rate; it errors with the clock's refusal when
 *     Ethereum cannot be sampled, and completes when the machine leaves `pending` or stops.
 *   - `retry()`: reads it again now, without waiting, while the read machine failed.
 *   - `close()`: stops the machine and closes its read machine.
 * @throws When the configuration cannot serve the transport support (`apiMethodTransportSupport.ts`).
 */
export function createTransactionReceiptMachine(
    connections: ChainConnections,
    transactionHash: string,
    options: TransactionReceiptMachineOptions = {}
) {
    const { backoff, transportSupport } = options;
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
    })
        .close()
        .start('pending', undefined, { pending: { transactionHash } });
    const startedAt = Date.now();

    // An estimate, not a count read from the chain: Ethereum's clock is a line fitted to the block numbers it
    // sampled against our own time, and the blocks pending are where that line places now less where it places
    // `startedAt`, with no request made. The line is refitted as samples come in, so near a block boundary two
    // readings can differ by one block, and while the clock is not `tracking` it may be off by more (`trusted`).
    // Nothing is read until someone subscribes; each subscriber counts from the same `startedAt`.
    const blocksPendingEstimate$: Observable<BlocksPendingEstimate> = connections.ethereum.clock$.pipe(
        switchMap((clock) =>
            chainPositionEstimateOf$(clock).pipe(
                withLatestFrom(clock.state$.pipe(filter((state): state is LiveChainClockState => state.node !== 'closed'))),
                map(([{ position, trusted }, { data }]) => ({
                    blocks: position - Math.floor(positionAt(data, startedAt) ?? position),
                    trusted,
                }))
            )
        ),
        takeUntil(
            machine.state$.pipe(
                filter(({ node }) => node !== 'pending'),
                defaultIfEmpty(undefined)
            )
        )
    );

    return Object.assign(machine, {
        readMachine,
        blocksPendingEstimate$,
        retry: () => readMachine.retry(),
        close: () => {
            machine.stop();
            readMachine.close();
        },
    });
}

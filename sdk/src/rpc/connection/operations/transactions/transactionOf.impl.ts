import { type NodeData, type RunningMachineSet } from '@yaw-rx/ystate';
import { filter, map, type Observable, ReplaySubject, Subject, take, withLatestFrom } from 'rxjs';
import { type RpcConnection } from '../../../../proofRequest/connectedRead.js';

/** Thrown in a send request's gate when what sends the transaction is not usable. */
export class NotReadyToSendError extends Error {
    constructor(readonly waitingOn: RpcConnection[]) {
        super(`Not ready to send: waiting on ${waitingOn.join(', ')}.`);
        this.name = 'NotReadyToSendError';
    }
}

/** What a transaction's gate is given: what sends it, and what it is made for. */
export interface TransactionGateOptions<TMadeFor extends NodeData> {
    /** Whether what sends it (a wallet, or the chain's connection) is usable, as it changes. */
    usable$: Observable<boolean>;
    /** What a send request waits on while it is not usable. */
    waitingOn: RpcConnection[];
    /** What it is made for, from the data of any node the gate leaves, which each holds. */
    madeForOf: (data: TMadeFor) => TMadeFor;
}

/**
 * The gate of a transaction graph spreading `transactionOf`: a send request
 * while what sends it is usable moves to `sending`, and while it is not, to
 * `notReadyToSend` with `waitingOn`; that node goes back to `ready` once it
 * is usable, or on `dismiss`. Each factory spreads `transitions` into its
 * own graph's `implement`, where ystate checks them against the graph.
 *
 * @param options What sends it, what a send request waits on, and what it is made for.
 * @returns The gate's transitions, and `send()` and `dismiss()`, the requests they take.
 */
export function transactionTransitions<TMadeFor extends NodeData>(options: TransactionGateOptions<TMadeFor>) {
    const { usable$, waitingOn, madeForOf } = options;
    const send$ = new Subject<void>();
    const dismiss$ = new Subject<void>();
    // What the transaction is made for, kept through the gate.
    const keep = (_request: unknown, _dest: unknown, source: TMadeFor): TMadeFor => madeForOf(source);
    return {
        transitions: {
            // A request while what sends it is not usable errors into `notReadyToSend`.
            send: {
                $: () =>
                    send$.pipe(
                        withLatestFrom(usable$),
                        map(([, usable]) => {
                            if (!usable) throw new NotReadyToSendError(waitingOn);
                        })
                    ),
                next: keep,
                error: (_notReady: unknown, _dest: unknown, source: TMadeFor) => ({ ...madeForOf(source), waitingOn }),
            },
            readyToSend: { $: () => usable$.pipe(filter(Boolean)), next: keep },
            dismiss: { $: () => dismiss$, next: keep },
        },
        send: () => send$.next(),
        dismiss: () => dismiss$.next(),
    };
}

/**
 * A started transaction machine with its controls. Once it is `sent`,
 * `receiptOf` starts the receipt machine following it, which this machine
 * owns and stops when it stops.
 *
 * @param machine The running machine, started on its own graph.
 * @param requests The gate's `send()` and `dismiss()` (`transactionTransitions`).
 * @param sent$ What `sent` holds, as the machine enters it.
 * @param receiptOf The receipt machine following the transaction, made with what `sent` holds.
 * @returns The running machine. Its controls and members:
 *   - `send()`: sends it, from `ready`, `declined`, `refused` or `sendFailed`.
 *   - `dismiss()`: leaves `notReadyToSend` for `ready` without sending.
 *   - `receipt$`: the receipt machine following it, once it is `sent`.
 *   - `stop()`: stops the machine and its receipt machine.
 */
export function withTransactionControls<TMachine extends RunningMachineSet, TSent, TReceipt extends RunningMachineSet>(
    machine: TMachine,
    requests: { send(): void; dismiss(): void },
    sent$: Observable<TSent>,
    receiptOf: (sent: TSent) => TReceipt
) {
    const receipt$ = new ReplaySubject<TReceipt>(1);
    const receiptStart = sent$
        .pipe(
            take(1),
            map((sent) => receiptOf(sent))
        )
        .subscribe(receipt$);
    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = machine;
    return Object.assign(machine, {
        send: requests.send,
        dismiss: requests.dismiss,
        receipt$: receipt$.asObservable(),
        stop: () => {
            stop();
            receiptStart.unsubscribe();
            receipt$.pipe(take(1)).subscribe((receipt) => receipt.stop());
            receipt$.complete();
        },
    });
}

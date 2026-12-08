import { filter, map, type Observable, ReplaySubject, Subject, take, withLatestFrom } from 'rxjs';
import { type RpcConnection } from '../../../../proofRequest/connectedRead.js';
import { type GraphState, requestOutcomes } from '../../../../utils/machines.js';

/** Thrown in a send request's gate when what sends the transaction is not usable. */
export class NotReadyToSendError extends Error {
    constructor(readonly waitingOn: RpcConnection[]) {
        super(`Not ready to send: waiting on ${waitingOn.join(', ')}.`);
        this.name = 'NotReadyToSendError';
    }
}

/** What a transaction's gate is given: what sends it, and what it is made for. */
export interface TransactionGateOptions<TMadeFor extends object> {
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
export function transactionTransitions<TMadeFor extends object>(options: TransactionGateOptions<TMadeFor>) {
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
 * The transitions out of `sending` of a transaction graph spreading
 * `transactionOf`: one send per entry into `sending`, shared by them, each
 * taken by the send's outcome on it, entering its node with the outcome's
 * data.
 *
 * @param state$ The machine's states, from `stateOf$`.
 * @param send The send, given what `sending` holds; it ends as the transition it takes and that node's data.
 * @returns The transitions `sent`, `declined`, `refused` and `sendFailed`.
 */
export function sendingTransitions<
    TState extends GraphState,
    TOutcome extends { transition: 'sent' | 'declined' | 'refused' | 'sendFailed'; data: unknown },
>(state$: Observable<TState>, send: (data: Extract<TState, { node: 'sending' }>['data']) => Observable<TOutcome>) {
    const taking = requestOutcomes(state$, 'sending', send);
    const enter = <TData>(data: TData) => data;
    return {
        sent: { $: () => taking('sent'), next: enter },
        declined: { $: () => taking('declined'), next: enter },
        refused: { $: () => taking('refused'), next: enter },
        sendFailed: { $: () => taking('sendFailed'), next: enter },
    };
}

/**
 * A started transaction machine with its controls. Once it is `sent`,
 * `receiptOf` starts the receipt machine following it, which this machine
 * owns and closes when it closes.
 *
 * @param machine The running machine, started on its own graph.
 * @param requests The gate's `send()` and `dismiss()` (`transactionTransitions`).
 * @param sent$ What `sent` holds, as the machine enters it.
 * @param receiptOf The receipt machine following the transaction, made with what `sent` holds.
 * @returns The running machine. Its controls and members:
 *   - `send()`: sends it, from `ready`, `declined`, `refused` or `sendFailed`.
 *   - `dismiss()`: leaves `notReadyToSend` for `ready` without sending.
 *   - `receipt$`: the receipt machine following it, once it is `sent`.
 *   - `close()`: stops the machine and closes its receipt machine.
 */
export function withTransactionControls<TMachine extends { stop(): void }, TSent, TReceipt extends { close(): void }>(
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
    return Object.assign(machine, {
        send: requests.send,
        dismiss: requests.dismiss,
        receipt$: receipt$.asObservable(),
        close: () => {
            machine.stop();
            receiptStart.unsubscribe();
            receipt$.pipe(take(1)).subscribe((receipt) => receipt.close());
            receipt$.complete();
        },
    });
}

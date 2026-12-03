import { asapScheduler, filter, map, merge, observeOn, of, ReplaySubject, shareReplay, switchMap, take, timer } from 'rxjs';
import { atNode, dataOnEntry$, requestOnEntry$, stateOf$, type StartedMachine, withOutcome } from '../../utils/machines.js';
import { checkFailedWith, connectionCheck$, type ConnectionCheckSources, type TransportFailure } from './connectionCheck.js';
import { ConnectionProbeGraph, type ConnectionProbeState } from './connectionProbe.js';

/**
 * Starts a connection's probe: its checks, each one shown as it happens
 * (`ConnectionProbeGraph`), made from what comes in on the connection, its
 * transport failing, and its test query.
 *
 * - The first check starts at once.
 * - A check falls due again `intervalMs` after the last one started: in
 *   `connected` for the rest of that interval when something coming in
 *   passed it early, and at once when it ran the whole interval and sent
 *   the test query.
 * - While `connected`, the transport failing starts a check at once,
 *   carrying the failure, and the check fails with it.
 * - Each entry into `checking` makes one outcome, shared by its two outcome
 *   edges: the failure that started it, on the next tick so that `checking`
 *   shows on `state$`, or else one `connectionCheck$`. Either pass is
 *   `checkPassed`, and a failure is `checkFailed`, with the reason and the
 *   code the transport gave.
 *
 * @param sources What the connection's checks are made from.
 * @returns The running machine. Its owner ends it with `stop()`.
 */
export function createConnectionProbeMachine<TAnswer>(sources: ConnectionCheckSources<TAnswer>) {
    const started$ = new ReplaySubject<StartedMachine<ConnectionProbeState>>(1);
    const state$ = stateOf$(started$);

    // One outcome per entry into `checking`, shared by its outcome edges.
    const outcome$ = requestOnEntry$(state$, 'checking', ({ transportFailure }) =>
        transportFailure === undefined
            ? connectionCheck$(sources)
            : of(checkFailedWith(transportFailure)).pipe(observeOn(asapScheduler))
    );

    // When the last check started, read from the machine's own states and kept for the nodes after it.
    const lastCheckStartedAt$ = state$.pipe(
        filter(atNode('checking')),
        map(({ data }) => data.startedAt),
        shareReplay(1)
    );
    const keepingLastCheckStartedAt = lastCheckStartedAt$.subscribe();

    /**
     * The next check, due one interval after the last one started, on entry into `node`.
     *
     * @param node `connected` or `disconnected`.
     * @returns One emission, when the next check is due.
     */
    const nextCheckDueFrom$ = (node: 'connected' | 'disconnected') =>
        dataOnEntry$(state$, node).pipe(
            switchMap(() => lastCheckStartedAt$.pipe(take(1))),
            switchMap((lastCheckStartedAt) => timer(Math.max(0, lastCheckStartedAt + sources.intervalMs - Date.now())))
        );

    /**
     * The transport failing while `connected`: a check starts at once, carrying the failure.
     *
     * @returns Each failure, while the machine is `connected`.
     */
    const transportFailedWhileConnected$ = () =>
        dataOnEntry$(state$, 'connected').pipe(switchMap(() => sources.transportFailures$));

    const machine = ConnectionProbeGraph.implement({
        checkDue: {
            $: () =>
                merge(
                    merge(dataOnEntry$(state$, 'unknown'), nextCheckDueFrom$('connected'), nextCheckDueFrom$('disconnected')).pipe(
                        map((): TransportFailure | undefined => undefined)
                    ),
                    transportFailedWhileConnected$()
                ),
            next: (transportFailure: TransportFailure | undefined) => ({ startedAt: Date.now(), transportFailure }),
        },
        checkPassed: {
            $: () => merge(withOutcome(outcome$, 'passedByEvidence'), withOutcome(outcome$, 'passedByTestQuery')),
            next: ({ at }: { at: number }) => ({ checkedAt: at }),
        },
        checkFailed: {
            $: () => withOutcome(outcome$, 'failed'),
            next: ({ at, reason, code }: { at: number; reason: string; code: number | undefined }) => ({
                since: at,
                reason,
                code,
            }),
        },
    });

    const running = machine.close().start('unknown');
    started$.next(running);
    running.status$.pipe(filter((status) => status !== 'running'), take(1)).subscribe(() => keepingLastCheckStartedAt.unsubscribe());
    return running;
}

/** A running connection probe. */
export type ConnectionProbeMachine = ReturnType<typeof createConnectionProbeMachine>;

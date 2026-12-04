import {
    asapScheduler,
    combineLatest,
    concatMap,
    defaultIfEmpty,
    defer,
    distinctUntilChanged,
    EMPTY,
    filter,
    finalize,
    map,
    merge,
    type Observable,
    observeOn,
    of,
    ReplaySubject,
    scan,
    skip,
    skipWhile,
    startWith,
    Subject,
    switchMap,
    take,
    takeUntil,
    tap,
    timer,
} from 'rxjs';
import { stateOf$, type StartedMachine } from '../../../utils/machines.js';
import {
    checkFailedWith,
    checkPassedNow,
    type ConnectionCheckSources,
    type ProbeCheck,
    type ProbeCheckOutcome,
    testQueryCheck$,
    transportFailureCheck,
    type TransportFailure,
} from './check.js';
import { ConnectionProbeGraph, type ConnectionProbeState } from './ConnectionProbeGraph.js';

/** A probe's checks: the ones it makes due itself, and the one `checkNow()` forces. */
export interface ProbeChecks {
    /** The checks the probe makes due itself, read from its states, each as it falls due. */
    scheduled$: (state$: Observable<ConnectionProbeState>) => Observable<ProbeCheck>;
    /** The check `checkNow()` forces. */
    forced: () => ProbeCheck;
}

/** A check waiting in a probe's queue, with the subject its outcome goes to. */
interface QueuedProbeCheck extends ProbeCheck {
    outcome$: ReplaySubject<ProbeCheckOutcome>;
}

/**
 * Starts a probe (`ConnectionProbeGraph`) whose checks run one at a time,
 * from a queue. Every kind of probe is one: a connection's, the test
 * endpoints', and the network's union of them.
 *
 * - A check starts only once the one before it ended, so every query a
 *   check sent has been answered or has timed out before the next check
 *   sends its own. A probe's answers do not say which query they answer (a
 *   pong carries no id, or always the same one; identical http requests are
 *   combined), so this is what makes an answer belong to the check that is
 *   running.
 * - The checks the probe makes due itself (`scheduled$`), its heartbeat
 *   among them, and the checks `checkNow()` forces go through the same
 *   queue, so the heartbeat waits while a forced check runs.
 * - `checkNow()` forces a check: subscribing queues one, and emits how that
 *   check ended. A caller that unsubscribes before it ends leaves it
 *   queued, and it still runs. Once the probe stops, it completes without
 *   emitting.
 * - The machine enters `checking` as a check starts, with when it started
 *   and the transport failure that started it, and leaves it for
 *   `connected` or `disconnected` as the check ends.
 *
 * @param checks The checks the probe makes due itself, and the one `checkNow()` forces.
 * @returns The running probe, with `checkNow()`. Its owner ends it with `stop()`.
 */
export function startProbeMachine({ scheduled$, forced }: ProbeChecks) {
    const started$ = new ReplaySubject<StartedMachine<ConnectionProbeState>>(1);
    const state$ = stateOf$(started$);
    const queued = new Subject<QueuedProbeCheck>();
    const checkStarted = new Subject<{ startedAt: number; transportFailure: TransportFailure | undefined }>();
    const checkEnded = new Subject<ProbeCheckOutcome>();

    const machine = ConnectionProbeGraph.implement({
        checkDue: {
            $: () => checkStarted,
            next: (started: { startedAt: number; transportFailure: TransportFailure | undefined }) => started,
        },
        checkPassed: {
            $: () => checkEnded.pipe(filter((outcome): outcome is Extract<ProbeCheckOutcome, { passed: true }> => outcome.passed)),
            next: ({ at }: Extract<ProbeCheckOutcome, { passed: true }>) => ({ checkedAt: at }),
        },
        checkFailed: {
            $: () => checkEnded.pipe(filter((outcome): outcome is Extract<ProbeCheckOutcome, { passed: false }> => !outcome.passed)),
            next: ({ at, reason, code }: Extract<ProbeCheckOutcome, { passed: false }>) => ({ since: at, reason, code }),
        },
    });

    const running = machine.close().start('unknown');
    started$.next(running);
    const stopped$ = running.status$.pipe(
        filter((status) => status !== 'running'),
        take(1)
    );

    // The machine between checks: in any node but `checking`.
    const betweenChecks$ = state$.pipe(
        filter(({ node }) => node !== 'checking'),
        take(1)
    );

    // The queue: each check starts once the one before it ended and the machine has left `checking`. Both the start
    // and the end go out on the next tick, so that each node shows on `state$` and its edges are subscribed.
    const runningChecks = queued
        .pipe(
            concatMap(({ transportFailure, check$, outcome$ }) =>
                betweenChecks$.pipe(
                    observeOn(asapScheduler),
                    switchMap(() => {
                        checkStarted.next({ startedAt: Date.now(), transportFailure });
                        return check$().pipe(take(1), defaultIfEmpty(undefined), observeOn(asapScheduler));
                    }),
                    map((outcome) => outcome ?? checkFailedWith({ reason: 'The check ended without an outcome.' })),
                    tap((outcome) => {
                        checkEnded.next(outcome);
                        outcome$.next(outcome);
                    }),
                    finalize(() => outcome$.complete())
                )
            )
        )
        .subscribe();

    /**
     * Queues a check.
     *
     * @param check The check.
     * @returns How it ended, once; nothing if the probe stops first.
     */
    const enqueue = (check: ProbeCheck): Observable<ProbeCheckOutcome> => {
        const outcome$ = new ReplaySubject<ProbeCheckOutcome>(1);
        queued.next({ ...check, outcome$ });
        return outcome$.pipe(take(1), takeUntil(stopped$));
    };

    const scheduling = scheduled$(state$).subscribe((check) => {
        enqueue(check);
    });
    stopped$.subscribe(() => {
        scheduling.unsubscribe();
        runningChecks.unsubscribe();
    });

    return Object.assign(running, {
        /**
         * Forces a check: subscribing queues one.
         *
         * @returns How that check ended, once; nothing if the probe stops first.
         */
        checkNow: (): Observable<ProbeCheckOutcome> => defer(() => enqueue(forced())),
    });
}

/**
 * Starts a connection's probe (`ConnectionProbeGraph`): its checks, each one
 * shown as it happens, made from what comes in on the connection, its
 * transport failing, and its test query. Its checks run from a queue
 * (`startProbeMachine`).
 *
 * - The first check is due at once, and each next one `intervalMs` after
 *   the last one started. When it falls due, something having come in since
 *   the last check ended passes it at once; otherwise it is the test query,
 *   its heartbeat.
 * - While `connected`, the transport failing queues a check carrying the
 *   failure, and the check fails with it.
 * - The check `checkNow()` forces is the test query, sent when the check
 *   starts: only the answer to a query sent after the call passes it.
 *
 * @param sources What the connection's checks are made from.
 * @returns The running probe, with `checkNow()`. Its owner ends it with `stop()`.
 */
export function createConnectionProbeMachine<TAnswer>(sources: ConnectionCheckSources<TAnswer>) {
    const testQueryCheck = (): ProbeCheck => ({ transportFailure: undefined, check$: () => testQueryCheck$(sources) });
    return startProbeMachine({
        scheduled$: (state$) =>
            state$.pipe(
                // Each state, with when the last check started.
                scan<ConnectionProbeState, { state?: ConnectionProbeState; lastCheckStartedAt: number }>(
                    ({ lastCheckStartedAt }, state) => ({
                        state,
                        lastCheckStartedAt: state.node === 'checking' ? state.data.startedAt : lastCheckStartedAt,
                    }),
                    { lastCheckStartedAt: -Infinity }
                ),
                switchMap(({ state, lastCheckStartedAt }) => {
                    if (state === undefined || state.node === 'checking') return EMPTY;
                    const due$ = combineLatest([
                        sources.received$.pipe(
                            take(1),
                            map(() => true),
                            startWith(false)
                        ),
                        timer(Math.max(0, lastCheckStartedAt + sources.intervalMs - Date.now())),
                    ]).pipe(
                        take(1),
                        map(([received]): ProbeCheck => (received ? { transportFailure: undefined, check$: () => of(checkPassedNow()) } : testQueryCheck()))
                    );
                    if (state.node !== 'connected') return due$;
                    return merge(due$, sources.transportFailures$.pipe(map(transportFailureCheck))).pipe(take(1));
                })
            ),
        forced: testQueryCheck,
    });
}

/** A running probe, with `checkNow()`: a connection's, the test endpoints', or the network's union of them. */
export type ConnectionProbeMachine = ReturnType<typeof startProbeMachine>;

/** The state a probe's check ends in: `connected` or `disconnected`. */
export type ProbeCheckEnded = Extract<ConnectionProbeState, { node: 'connected' | 'disconnected' }>;

/**
 * A probe's next check to start from now, as it ends. A check already
 * running is not it.
 *
 * @param probe The running probe.
 * @returns The state the check ends in, once.
 */
export const nextCheckEnded$ = (probe: Pick<ConnectionProbeMachine, 'state$'>): Observable<ProbeCheckEnded> =>
    probe.state$.pipe(
        // The state the probe is in now, replayed as it is subscribed; then until its next check starts.
        skip(1),
        skipWhile((state) => state.node !== 'checking'),
        filter((state): state is ProbeCheckEnded => state.node === 'connected' || state.node === 'disconnected'),
        take(1)
    );

/**
 * Whether a probe's next check to start from now passed. A probe that stops
 * before it ends one counts as failed.
 *
 * @param probe The running probe.
 * @returns Whether the check passed, once.
 */
export const nextCheckPassed$ = (probe: Pick<ConnectionProbeMachine, 'state$'>): Observable<boolean> =>
    nextCheckEnded$(probe).pipe(
        map(({ node }) => node === 'connected'),
        defaultIfEmpty(false)
    );

/**
 * Whether the check `checkNow()` forces on a probe passed. A probe that
 * stops before it ends it counts as failed.
 *
 * @param probe The running probe.
 * @returns Whether the forced check passed, once.
 */
export const forcedCheckPassed$ = (probe: Pick<ConnectionProbeMachine, 'checkNow'>): Observable<boolean> =>
    probe.checkNow().pipe(
        map(({ passed }) => passed),
        defaultIfEmpty(false)
    );

/**
 * Whether a probe has found its connection disconnected, as it changes: its
 * last check failed. Before its first check ends, it has found nothing, and
 * a connection the app did not configure has no probe and is never there.
 *
 * @param probe The connection's probe, or `undefined` when not configured.
 * @returns `true` while it has found the connection disconnected.
 */
export const foundDisconnected$ = (probe: Pick<ConnectionProbeMachine, 'state$'> | undefined): Observable<boolean> =>
    probe === undefined
        ? of(true)
        : probe.state$.pipe(
              map(({ node }) => node === 'disconnected'),
              distinctUntilChanged()
          );

/**
 * Each check a probe starts from now because a request failed to reach its
 * endpoint: a read that failed against the connection.
 *
 * @param probe The running probe.
 * @returns The transport failure each such check started with.
 */
export const transportFailureCheckStarted$ = (probe: Pick<ConnectionProbeMachine, 'state$'>): Observable<TransportFailure> =>
    probe.state$.pipe(
        // The state the probe is in now, replayed as it is subscribed.
        skip(1),
        map((state) => (state.node === 'checking' ? state.data.transportFailure : undefined)),
        filter((failure): failure is TransportFailure => failure !== undefined)
    );

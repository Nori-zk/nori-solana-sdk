import { defaultIfEmpty, distinctUntilChanged, filter, map, type Observable, of, skip, skipWhile, switchMap, take } from 'rxjs';
import { type TransportFailure } from './check.js';
import { type ConnectionProbeState } from './connectionProbe.js';
import { type ConnectionProbeMachine } from './connectionProbe.impl.js';

/** The state a probe's check ends in: `connected` or `disconnected`. */
export type ProbeCheckEnded = Extract<ConnectionProbeState, { node: 'connected' | 'disconnected' }>;

/**
 * A probe's first check, whichever way it ended, read from its state, so a
 * check that ended before it is subscribed counts.
 *
 * @param probe The running probe.
 * @returns The state the first check ended in, once.
 */
export const firstCheckEnded$ = (probe: Pick<ConnectionProbeMachine, 'state$'>): Observable<ProbeCheckEnded> =>
    probe.state$.pipe(
        filter((state): state is ProbeCheckEnded => state.node === 'connected' || state.node === 'disconnected'),
        take(1)
    );

/**
 * Each check a probe ends in `node`, from now on, with what it carries.
 *
 * @param probe The running probe.
 * @param node `connected` or `disconnected`.
 * @returns The probe's state as each such check ends.
 */
export const checkEndedIn$ = <TNode extends ProbeCheckEnded['node']>(
    probe: Pick<ConnectionProbeMachine, 'event$' | 'state$'>,
    node: TNode
): Observable<Extract<ProbeCheckEnded, { node: TNode }>> =>
    probe.event$.pipe(
        filter(({ to }) => to === node),
        switchMap(() =>
            probe.state$.pipe(
                filter((state): state is Extract<ProbeCheckEnded, { node: TNode }> => state.node === node),
                take(1)
            )
        )
    );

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

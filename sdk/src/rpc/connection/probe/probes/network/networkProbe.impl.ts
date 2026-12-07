import { EMPTY, first, map, merge, type Observable, of, scan, switchMap, take, timer } from 'rxjs';
import { checkFailedWith, checkPassedNow, type ProbeCheck, type ProbeCheckOutcome } from '../../check.js';
import { type ConnectionProbeMachine, startProbeMachine } from '../../connectionProbe.impl.js';
import { forcedCheckPassed$, nextCheckPassed$ } from '../../connectionProbeOutcomes.js';

/** A member of the union: a running probe, read through its `state$`, whose checks `checkNow()` forces. */
type UnionMember = Pick<ConnectionProbeMachine, 'state$' | 'checkNow'>;

/**
 * The union of the members' checks: passed as soon as one passes, failed
 * once every one has failed.
 *
 * @param memberChecks Whether each member's check passed, once each.
 * @returns How the union's check ended, once.
 */
const unionOf$ = (memberChecks: Observable<boolean>[]): Observable<ProbeCheckOutcome> =>
    memberChecks.length === 0
        ? of(checkFailedWith({ reason: 'No connection is configured.' }))
        : merge(...memberChecks).pipe(
              scan(
                  (soFar: { passed: boolean; failed: number }, passed) => ({
                      passed: soFar.passed || passed,
                      failed: soFar.failed + (passed ? 0 : 1),
                  }),
                  { passed: false, failed: 0 }
              ),
              first(({ passed, failed }) => passed || failed === memberChecks.length),
              map(({ passed }) =>
                  passed ? checkPassedNow() : checkFailedWith({ reason: 'Every connection and the test endpoints failed their checks.' })
              )
          );

/**
 * Starts the network's probe, `network.connectionProbe`
 * (`ConnectionProbeGraph`): the union of every configured connection's
 * probe and the fallback loop's. If any connection is up, we are up. The
 * network machine is driven by it. Its checks run from a queue, as every
 * probe's do (`startProbeMachine`).
 *
 * - Its members are references to their running probes, passed in once the
 *   transports exist; a transport the app did not configure is never one.
 * - The check it makes due itself: the first at once, and the next one
 *   `intervalMs` after the last one ended. From then on it follows the
 *   members' own next checks: it passes as soon as one of them passes, and
 *   fails once every member has been through `checking` and come out
 *   `disconnected`. That outcome is then queued as its check.
 * - The check `checkNow()` forces calls `checkNow()` on every member, so
 *   each member queues a check of its own, and a member that is itself a
 *   union does the same down to the connections. It passes as soon as one
 *   of those checks passes, and fails once every one has failed. The union
 *   answering early leaves the members' checks queued, and they still run.
 *
 * @param members$ The running probes it is the union of, once they exist: the fallback loop's and every connection's.
 * @param intervalMs How long after a check ends the next one falls due, in ms.
 * @returns The running probe, with `checkNow()`. Its owner ends it with `stop()`.
 */
export function createNetworkConnectionProbeMachine(members$: Observable<readonly UnionMember[]>, intervalMs: number) {
    const membersOnce$ = members$.pipe(take(1));
    return startProbeMachine({
        scheduled$: (state$) =>
            state$.pipe(
                switchMap((state) =>
                    state.node === 'checking'
                        ? EMPTY
                        : timer(state.node === 'unknown' ? 0 : intervalMs).pipe(
                              switchMap(() => membersOnce$),
                              switchMap((members) => unionOf$(members.map(nextCheckPassed$))),
                              map((outcome): ProbeCheck => ({ transportFailure: undefined, check$: () => of(outcome) }))
                          )
                )
            ),
        forced: (): ProbeCheck => ({
            transportFailure: undefined,
            check$: () => membersOnce$.pipe(switchMap((members) => unionOf$(members.map(forcedCheckPassed$)))),
        }),
    });
}

/** The network's running probe. */
export type NetworkConnectionProbeMachine = ReturnType<typeof createNetworkConnectionProbeMachine>;

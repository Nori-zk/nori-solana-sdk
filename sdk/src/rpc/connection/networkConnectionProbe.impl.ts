import { filter, first, map, merge, NEVER, type Observable, ReplaySubject, scan, switchMap, take, timer } from 'rxjs';
import { dataOnEntry$, requestOnEntry$, stateOf$, type StartedMachine } from '../../utils/machines.js';
import { type ConnectionProbeMachine } from './connectionProbe.impl.js';
import { ConnectionProbeGraph, type ConnectionProbeState } from './connectionProbe.js';

/** How one of the union's checks ended, and when. */
type UnionCheck = { passed: boolean; at: number };

/**
 * One member's next check, from when it next starts one: whether it passed.
 *
 * @param member A member's running probe.
 * @returns Whether its next check passed, once.
 */
const nextCheckPassed$ = (member: Pick<ConnectionProbeMachine, 'event$'>): Observable<boolean> =>
    member.event$.pipe(
        filter(({ to }) => to === 'checking'),
        take(1),
        switchMap(() =>
            member.event$.pipe(
                filter(({ to }) => to === 'connected' || to === 'disconnected'),
                take(1)
            )
        ),
        map(({ to }) => to === 'connected')
    );

/**
 * Starts the network's probe, `network.connectionProbe`
 * (`ConnectionProbeGraph`): the union of every configured connection's
 * probe and the fallback loop's. If any connection is up, we are up. The
 * network machine is driven by it.
 *
 * - Its members are references to their running probes, passed in once the
 *   transports exist; a transport the app did not configure is never one.
 * - The first check starts at once, and the next one `intervalMs` after the
 *   last one ended.
 * - A check passes as soon as a member passes a check that started after
 *   this one started. It fails once every member has been through
 *   `checking` since and come out `disconnected`.
 *
 * @param members$ The running probes it is the union of, once they exist: the fallback loop's and every connection's.
 * @param intervalMs How long after a check ends the next one falls due, in ms.
 * @returns The running probe. Its owner ends it with `stop()`.
 */
export function createNetworkConnectionProbeMachine(
    members$: Observable<readonly Pick<ConnectionProbeMachine, 'event$'>[]>,
    intervalMs: number
) {
    const started$ = new ReplaySubject<StartedMachine<ConnectionProbeState>>(1);
    const state$ = stateOf$(started$);

    // One union check per entry into `checking`, shared by its outcome edges.
    const checked$ = requestOnEntry$(state$, 'checking', () =>
        members$.pipe(
            take(1),
            switchMap((members) =>
                members.length === 0
                    ? NEVER
                    : merge(...members.map(nextCheckPassed$)).pipe(
                          scan(
                              (soFar: { passed: boolean; failed: number }, passed) => ({
                                  passed: soFar.passed || passed,
                                  failed: soFar.failed + (passed ? 0 : 1),
                              }),
                              { passed: false, failed: 0 }
                          ),
                          first(({ passed, failed }) => passed || failed === members.length),
                          map(({ passed }): UnionCheck => ({ passed, at: Date.now() }))
                      )
            )
        )
    );

    /**
     * The next check, one interval after entry into `node`.
     *
     * @param node `connected` or `disconnected`.
     * @returns One emission, when the next check is due.
     */
    const nextCheckDueFrom$ = (node: 'connected' | 'disconnected') => dataOnEntry$(state$, node).pipe(switchMap(() => timer(intervalMs)));

    const machine = ConnectionProbeGraph.implement({
        checkDue: {
            $: () => merge(dataOnEntry$(state$, 'unknown'), nextCheckDueFrom$('connected'), nextCheckDueFrom$('disconnected')),
            next: () => ({ startedAt: Date.now(), transportFailure: undefined }),
        },
        checkPassed: {
            $: () => checked$.pipe(filter(({ passed }) => passed)),
            next: ({ at }: UnionCheck) => ({ checkedAt: at }),
        },
        checkFailed: {
            $: () => checked$.pipe(filter(({ passed }) => !passed)),
            next: ({ at }: UnionCheck) => ({
                since: at,
                reason: 'Every connection and the test endpoints failed their checks.',
                code: undefined,
            }),
        },
    });

    const running = machine.close().start('unknown');
    started$.next(running);
    return running;
}

/** The network's running probe. */
export type NetworkConnectionProbeMachine = ReturnType<typeof createNetworkConnectionProbeMachine>;

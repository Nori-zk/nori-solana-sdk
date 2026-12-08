import { defer, firstValueFrom, map, NEVER, Observable, of, Subject, throwError, timer, toArray } from 'rxjs';
import { type TransportFailure } from '../../rpc/connection/probe/check.js';
import { createConnectionProbeMachine } from '../../rpc/connection/probe/connectionProbe.impl.js';
import { createNetworkConnectionProbeMachine } from '../../rpc/connection/probe/probes/network/networkProbe.impl.js';
import { nodesUntil, statesDuring, waitForNode } from '../testUtils.js';

/**
 * A connection's probe over a channel the test drives: what comes in on it
 * (`received$`), its transport failing (`transportFailures$`), and a test
 * query that answers while `channel.answers`, after `channel.answerAfterMs`,
 * counting each query sent and how many were in flight at once.
 *
 * @param intervalMs How long after a check starts the next one falls due.
 * @param timeoutMs How long the test query may go unanswered once sent.
 * @returns The probe, and the channel.
 */
function probeOver(intervalMs = 100, timeoutMs = 100) {
    const received$ = new Subject<void>();
    const transportFailures$ = new Subject<TransportFailure>();
    const channel = { answers: true, answerAfterMs: 10, queries: 0, inFlight: 0, mostInFlight: 0 };
    const testQuery = (queryTimeoutMs: number): Observable<string> =>
        defer(() => {
            channel.queries++;
            channel.inFlight++;
            channel.mostInFlight = Math.max(channel.mostInFlight, channel.inFlight);
            const answer$ = channel.answers ? timer(channel.answerAfterMs).pipe(map(() => 'answer')) : NEVER;
            return new Observable<string>((subscriber) => {
                const timeout = setTimeout(() => subscriber.error(new Error('The test query got no answer.')), queryTimeoutMs);
                const subscription = answer$.subscribe(subscriber);
                return () => {
                    clearTimeout(timeout);
                    subscription.unsubscribe();
                    channel.inFlight--;
                };
            });
        });
    const probe = createConnectionProbeMachine({ received$, transportFailures$, testQuery, intervalMs, timeoutMs });
    return { probe, channel, received$, transportFailures$ };
}

describe('a connection\'s probe', () => {
    test('its first check is due at once: the test query is sent, and its answer passes it', async () => {
        const { probe, channel } = probeOver();
        expect(await nodesUntil(probe, 'connected')).toEqual(['checking', 'connected']);
        expect(channel.queries).toBe(1);
        probe.stop();
    });

    test('something coming in on the connection passes the next check without a test query', async () => {
        const { probe, channel, received$ } = probeOver(100);
        await waitForNode(probe, 'connected');
        const queriesBefore = channel.queries;

        received$.next();
        const moves = await nodesUntil(probe, 'connected');

        expect(moves).toEqual(['checking', 'connected']);
        expect(channel.queries).toBe(queriesBefore);
        probe.stop();
    });

    test('with nothing coming in, the test query goes, and no answer within its timeout fails the check, saying why', async () => {
        const { probe, channel } = probeOver(100, 100);
        await waitForNode(probe, 'connected');

        channel.answers = false;
        const disconnected = await waitForNode(probe, 'disconnected', 2_000);

        expect(disconnected.data.reason).toContain('got no answer');
        expect(disconnected.data.code).toBeUndefined();
        probe.stop();
    });

    test('while connected, the transport failing fails a check at once, with its reason and code', async () => {
        const { probe, transportFailures$ } = probeOver(60_000);
        await waitForNode(probe, 'connected');

        const moves = nodesUntil(probe, 'disconnected');
        transportFailures$.next({ reason: 'Limit exceeded', code: 1008 });

        expect(await moves).toEqual(['checking', 'disconnected']);
        const disconnected = await waitForNode(probe, 'disconnected');
        expect(disconnected.data).toEqual({ since: expect.any(Number), reason: 'Limit exceeded', code: 1008 });
        probe.stop();
    });

    test('a check that a transport failure started carries it while it runs', async () => {
        const { probe, transportFailures$ } = probeOver(60_000);
        await waitForNode(probe, 'connected');

        const checking = waitForNode(probe, 'checking');
        transportFailures$.next({ reason: 'dropped', code: 1006 });

        expect((await checking).data.transportFailure).toEqual({ reason: 'dropped', code: 1006 });
        probe.stop();
    });

    test('checkNow() forces a check, which passes through checking, sends the test query when it starts, and gives how it ended', async () => {
        const { probe, channel } = probeOver(60_000);
        await waitForNode(probe, 'connected');
        const queriesBefore = channel.queries;

        const moves = nodesUntil(probe, 'connected');
        const outcome = await firstValueFrom(probe.checkNow());

        expect(outcome).toEqual({ passed: true, at: expect.any(Number) });
        expect(await moves).toEqual(['checking', 'connected']);
        expect(channel.queries).toBe(queriesBefore + 1);
        probe.stop();
    });

    test('a forced check that gets no answer fails, and checkNow() gives the failure', async () => {
        const { probe, channel } = probeOver(60_000, 50);
        await waitForNode(probe, 'connected');

        channel.answers = false;
        const outcome = await firstValueFrom(probe.checkNow());

        expect(outcome).toEqual({ passed: false, at: expect.any(Number), reason: expect.any(String), code: undefined });
        probe.stop();
    });

    test('checks run one at a time: several forced at once queue, and no two test queries are ever in flight together', async () => {
        const { probe, channel } = probeOver(60_000);
        channel.answerAfterMs = 30;
        await waitForNode(probe, 'connected');

        const outcomes = await Promise.all([1, 2, 3].map(() => firstValueFrom(probe.checkNow())));

        expect(outcomes.every(({ passed }) => passed)).toBe(true);
        expect(channel.mostInFlight).toBe(1);
        probe.stop();
    });

    test('a check forced after the probe stopped ends without an outcome', async () => {
        const { probe } = probeOver();
        await waitForNode(probe, 'connected');
        probe.stop();

        const outcomes = await firstValueFrom(probe.checkNow().pipe(toArray()));
        expect(outcomes).toEqual([]);
    });
});

describe('the network\'s probe: the union of the connections\' probes', () => {
    /**
     * A member whose forced and due checks pass while `member.up`.
     *
     * @returns The member and its switch.
     */
    function member() {
        const state = { up: true };
        const probe = createConnectionProbeMachine({
            received$: NEVER,
            transportFailures$: NEVER,
            testQuery: () => (state.up ? of('answer') : throwError(() => new Error('no answer'))),
            intervalMs: 50,
            timeoutMs: 50,
        });
        return { probe, state };
    }

    test('if any member is up, the union is up', async () => {
        const up = member();
        const down = member();
        down.state.up = false;
        const union = createNetworkConnectionProbeMachine(of([up.probe, down.probe]), 50);

        await waitForNode(union, 'connected');
        const states = (await statesDuring(union, 300)).map(({ node }) => node);
        expect(states).not.toContain('disconnected');
        [union, up.probe, down.probe].forEach((probe) => probe.stop());
    });

    test('the union fails a check only once every member has failed one', async () => {
        const first = member();
        const second = member();
        const union = createNetworkConnectionProbeMachine(of([first.probe, second.probe]), 50);
        await waitForNode(union, 'connected');

        first.state.up = false;
        const whileOneUp = (await statesDuring(union, 300)).map(({ node }) => node);
        expect(whileOneUp).not.toContain('disconnected');

        second.state.up = false;
        const disconnected = await waitForNode(union, 'disconnected', 2_000);
        expect(disconnected.data.reason).toContain('Every connection');
        [union, first.probe, second.probe].forEach((probe) => probe.stop());
    });

    test('a check forced on the union forces one on every member, and passes as soon as one of them passes', async () => {
        const first = member();
        const second = member();
        first.state.up = false;
        const union = createNetworkConnectionProbeMachine(of([first.probe, second.probe]), 60_000);
        await waitForNode(first.probe, 'disconnected');
        await waitForNode(second.probe, 'connected');

        const firstChecks = nodesUntil(first.probe, 'disconnected');
        const secondChecks = nodesUntil(second.probe, 'connected');
        const outcome = await firstValueFrom(union.checkNow());

        expect(outcome.passed).toBe(true);
        expect(await firstChecks).toEqual(['checking', 'disconnected']);
        expect(await secondChecks).toEqual(['checking', 'connected']);
        [union, first.probe, second.probe].forEach((probe) => probe.stop());
    });

    test('a union with no member fails its checks: there is nothing to be up', async () => {
        const union = createNetworkConnectionProbeMachine(of([]), 50);
        const disconnected = await waitForNode(union, 'disconnected');
        expect(disconnected.data.reason).toContain('No connection is configured');
        union.stop();
    });
});

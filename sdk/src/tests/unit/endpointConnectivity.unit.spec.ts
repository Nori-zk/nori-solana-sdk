import { BehaviorSubject, defer, filter, firstValueFrom, type Observable, of, Subject, throwError } from 'rxjs';
import { httpConnection } from '../../rpc/connection/transport/http/httpConnection.impl.js';
import { EXPECTED_GENESIS_HASH, FAST_TIMINGS, statesDuring, testSubscriber, waitForNode } from '../testUtils.js';

type SolanaAnswer = 'answers' | 'down' | 'otherCluster';

/** A client of one endpoint: one request, answered with the genesis hash of the cluster it is on. */
interface EndpointClient {
    genesisHash$(): Observable<string>;
}

/**
 * A Solana endpoint set whose answers per endpoint and network the test
 * controls. Every request, the chain check and the probe's test query
 * included, goes through the connection's grants, so a request that gets no
 * answer is the probe's evidence. The first check runs as the machine
 * starts, so answers that matter to it are given up front.
 */
function startSolanaEndpoints(
    rpcUrls: string[],
    initialAnswers: Record<string, SolanaAnswer> = {}
) {
    const answers = new Map<string, SolanaAnswer>(
        rpcUrls.map((url) => [url, initialAnswers[url] ?? 'answers'])
    );
    const checked: string[] = [];
    const network$ = new BehaviorSubject<'online' | 'offline'>('online');
    const close$ = new Subject<void>();
    const answerOf = (url: string): Observable<string> =>
        defer(() => {
            checked.push(url);
            const answer = answers.get(url);
            if (answer === 'down') return throwError(() => new Error(`${url} did not answer.`));
            return of(answer === 'otherCluster' ? 'devnet' : EXPECTED_GENESIS_HASH);
        });
    const machine = httpConnection<EndpointClient>({
        ...FAST_TIMINGS,
        urls: rpcUrls,
        expectedChain: EXPECTED_GENESIS_HASH,
        // None turns a request away.
        transport: {
            clientOn: (url, send$) => ({ genesisHash$: () => send$(() => answerOf(url)) }),
            turnedAway: () => false,
        },
        askChain: (client) => client.genesisHash$(),
        networkWentOffline$: network$.pipe(
            filter((status) => status === 'offline')
        ),
        networkCameOnline$: network$.pipe(
            filter((status) => status === 'online')
        ),
        close$,
    });
    /** A read of the endpoint at `url`, on a machine of its own, as a read machine's would be. */
    const read = (url: string) => firstValueFrom(machine.clientOf(url, testSubscriber()).genesisHash$());
    return { machine, answers, checked, network$, read, close$ };
}

describe('HTTP connection machine, over Solana RPC endpoints', () => {
    test('moves on to the next endpoint when one is down', async () => {
        const { machine, checked, close$ } = startSolanaEndpoints(
            ['https://first.test', 'https://second.test'],
            { 'https://first.test': 'down' }
        );
        const ready = await waitForNode(machine, 'ready');
        expect(ready.data).toEqual(
            expect.objectContaining({ url: 'https://second.test' })
        );
        expect(checked[0]).toBe('https://first.test');
        expect(checked).toContain('https://second.test');
        close$.next();
    });

    test('an endpoint on another cluster says which, and keeps checking until one is right', async () => {
        const { machine, answers, close$ } = startSolanaEndpoints(
            ['https://only.test'],
            {
                'https://only.test': 'otherCluster',
            }
        );
        const wrong = await waitForNode(machine, 'wrongNetwork');
        expect(wrong.data).toEqual(
            expect.objectContaining({
                url: 'https://only.test',
                found: 'devnet',
                expected: EXPECTED_GENESIS_HASH,
                failedChecks: 1,
            })
        );
        answers.set('https://only.test', 'answers');
        await waitForNode(machine, 'ready');
        close$.next();
    });

    test('checks while ready stay on the endpoint that passed', async () => {
        const { machine, checked, close$ } = startSolanaEndpoints([
            'https://first.test',
            'https://second.test',
        ]);
        await waitForNode(machine, 'ready');
        const states = await statesDuring(machine, 350);
        close$.next();
        expect(new Set(states.map(({ node }) => node))).toEqual(new Set(['ready']));
        expect(new Set(checked)).toEqual(new Set(['https://first.test']));
    });

    test('a read that gets no answer fails the probe at once, and going offline and back recovers', async () => {
        const { machine, answers, read, network$, close$ } = startSolanaEndpoints(['https://only.test']);
        await waitForNode(machine, 'ready');
        answers.set('https://only.test', 'down');
        await expect(read('https://only.test')).rejects.toThrow('did not answer');
        await waitForNode(machine, 'waitingToRetry');
        network$.next('offline');
        await waitForNode(machine, 'offline');
        answers.set('https://only.test', 'answers');
        network$.next('online');
        await waitForNode(machine, 'ready');
        close$.next();
    });

    test('a read that gets no answer starts a check of the probe, which fails', async () => {
        const { machine, answers, read, close$ } = startSolanaEndpoints(['https://only.test']);
        await waitForNode(machine, 'ready');
        await waitForNode(machine.connectionProbe, 'connected');
        answers.set('https://only.test', 'down');
        await expect(read('https://only.test')).rejects.toThrow();
        const disconnected = await waitForNode(machine.connectionProbe, 'disconnected');
        expect(disconnected.data.reason).toContain('did not answer');
        close$.next();
    });
});

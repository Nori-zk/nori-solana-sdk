import { type Observable, switchMap, take, throwError, timeout } from 'rxjs';
import { type TransportFailure } from '../../check.js';
import { type ConnectionProbeMachine, createConnectionProbeMachine } from '../../connectionProbe.impl.js';

/**
 * What the Solana wallet's probe is made from.
 *
 * @template TReceived What a send through the wallet comes back with.
 * @template TAnswer What the test query answers with.
 */
export interface SolanaWalletConnectionProbeSources<TReceived, TAnswer> {
    /** The wallet in use's name, as it changes: what its sends are granted per. */
    name$: Observable<string>;
    /** What the sends through one wallet say of it, as they come back: those it answered, and those it did not. */
    evidenceOf: (name: string) => { received$: Observable<TReceived>; transportFailures$: Observable<TransportFailure> };
    /** One wallet read for the chains it serves: its answer once, or an error when it no longer registers itself. */
    testQuery: (name: string) => Observable<TAnswer>;
    /** How long a check waits for evidence before it sends the test query, in ms. */
    intervalMs: number;
    /** How long the test query may go unanswered, in ms. */
    timeoutMs: number;
}

/**
 * Starts the Solana wallet's probe (`ConnectionProbeGraph`): its checks of the wallet in use, made from every sign
 * and send through the wallet's grants. A send the wallet answered, an error answer included, passes a check; one
 * it did not answer fails it. With no send for a check interval, the test query goes: the wallet read for the chains
 * it serves. Before a wallet is in use, the test query fails at once.
 *
 * @param sources The wallet in use, the evidence per wallet, the test query and the timings.
 * @returns The running probe. Its owner ends it with `stop()`.
 */
export function createSolanaWalletConnectionProbeMachine<TReceived, TAnswer>(
    sources: SolanaWalletConnectionProbeSources<TReceived, TAnswer>
): ConnectionProbeMachine {
    return createConnectionProbeMachine({
        received$: sources.name$.pipe(switchMap((name) => sources.evidenceOf(name).received$)),
        transportFailures$: sources.name$.pipe(switchMap((name) => sources.evidenceOf(name).transportFailures$)),
        // Until a wallet is in use there is nothing to read, and the test query fails at once. The wallet in use's name
        // is replayed as soon as it is asked for, before a timeout of 0 ms fires.
        testQuery: () =>
            sources.name$.pipe(
                take(1),
                timeout({ first: 0, with: () => throwError(() => new Error('No wallet is in use.')) }),
                switchMap((name) => sources.testQuery(name))
            ),
        intervalMs: sources.intervalMs,
        timeoutMs: sources.timeoutMs,
    });
}

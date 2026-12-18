import { type Observable, switchMap, take, throwError, timeout } from 'rxjs';
import { type ConnectionProbeMachine, createConnectionProbeMachine } from '../../../connection/probe/connectionProbe.impl2.js';
import { type ConnectionEvidence } from '../../../connection/transport/http/grants2.js';

/**
 * What the Solana wallet's probe is made from.
 *
 * @template TReceived What a send through the wallet comes back with.
 * @template TAnswer What the test query answers with.
 */
export interface SolanaWalletConnectionProbeSources<TReceived, TAnswer> {
    /** The wallet in use's URI, as it changes: what its sends are granted per. */
    uri$: Observable<string>;
    /** What the sends through one wallet say of it, as they come back: those it answered, and those it did not. */
    reachabilityEvidence: (uri: string) => ConnectionEvidence<TReceived>;
    /**
     * The wallet in use read for the chains it serves, given `timeoutMs`: its answer once, or an error when it no
     * longer registers itself.
     */
    testQuery: (timeoutMs: number) => Observable<TAnswer>;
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
        received$: sources.uri$.pipe(switchMap((uri) => sources.reachabilityEvidence(uri).received$)),
        transportFailures$: sources.uri$.pipe(switchMap((uri) => sources.reachabilityEvidence(uri).transportFailures$)),
        // Until a wallet is in use there is nothing to read, and the test query fails at once. The wallet in use's URI
        // is replayed as soon as it is asked for, before a timeout of 0 ms fires.
        testQuery: (timeoutMs) =>
            sources.uri$.pipe(
                take(1),
                timeout({ first: 0, with: () => throwError(() => new Error('No wallet is in use.')) }),
                switchMap(() => sources.testQuery(timeoutMs))
            ),
        intervalMs: sources.intervalMs,
        timeoutMs: sources.timeoutMs,
    });
}

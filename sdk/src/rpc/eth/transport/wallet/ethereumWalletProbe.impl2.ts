import { merge, type Observable, switchMap, take, throwError, timeout } from 'rxjs';
import { type TransportFailure } from '../../../connection/probe/check2.js';
import { type ConnectionProbeMachine, createConnectionProbeMachine } from '../../../connection/probe/connectionProbe.impl2.js';
import { type ConnectionEvidence } from '../../../connection/transport/http/grants2.js';

/**
 * What the Ethereum wallet's probe is made from.
 *
 * @template TAnswer What a request to the wallet, and the test query, answer with.
 */
export interface EthereumWalletConnectionProbeSources<TAnswer> {
    /** The chosen wallet's URI, as it changes: what its requests are granted per. */
    uri$: Observable<string>;
    /** What the requests to one wallet say of it, as they come back: those it answered, and those it did not. */
    reachabilityEvidence: (uri: string) => ConnectionEvidence<TAnswer>;
    /** The chosen wallet disconnecting from every chain (EIP-1193 `disconnect`). */
    disconnected$: Observable<TransportFailure>;
    /**
     * One wallet asked through the grants for its chain, given `timeoutMs`: its answer once, or an error when it fails
     * or goes unanswered for `timeoutMs` from when the grants send it (the wait for its turn is not counted).
     */
    testQuery: (timeoutMs: number) => Observable<string>;
    /** How long a check waits for evidence before it sends the test query, in ms. */
    intervalMs: number;
    /** How long a request of the test query may go unanswered once sent, in ms. */
    timeoutMs: number;
}

/**
 * Starts the Ethereum wallet's probe (`ConnectionProbeGraph`): its checks of
 * the chosen wallet, made from every request sent to it through the
 * wallet's grants. A request the wallet answered, an error answer included,
 * passes a check; one it did not answer, or the wallet disconnecting from
 * every chain, fails it. With no request for a check interval, the test
 * query goes: the wallet asked for its chain (`eth_chainId`), through the
 * grants like every request, timed from when it is sent. Only its being
 * answered counts. Before a wallet is chosen, the test query fails at once.
 *
 * @param sources The chosen wallet, the evidence per wallet, its disconnects, the test query and the timings.
 * @returns The running probe. Its owner ends it with `stop()`.
 */
export function createEthereumWalletConnectionProbeMachine<TAnswer>(
    sources: EthereumWalletConnectionProbeSources<TAnswer>
): ConnectionProbeMachine {
    return createConnectionProbeMachine({
        received$: sources.uri$.pipe(switchMap((uri) => sources.reachabilityEvidence(uri).received$)),
        transportFailures$: merge(
            sources.uri$.pipe(switchMap((uri) => sources.reachabilityEvidence(uri).transportFailures$)),
            sources.disconnected$
        ),
        // Until a wallet is chosen there is nothing to ask, and the test query fails at once. The chosen wallet's URI is
        // replayed as soon as it is asked for, before a timeout of 0 ms fires.
        testQuery: (timeoutMs) =>
            sources.uri$.pipe(
                take(1),
                timeout({ first: 0, with: () => throwError(() => new Error('No wallet has been chosen.')) }),
                switchMap(() => sources.testQuery(timeoutMs))
            ),
        intervalMs: sources.intervalMs,
        timeoutMs: sources.timeoutMs,
    });
}

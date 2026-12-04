import { map, type Observable, shareReplay, switchMap } from 'rxjs';
import { type ConnectionProbeMachine } from '../probe/ConnectionProbeGraph.impl.js';
import { chainOfRpcUrl$, type ConnectionChain } from './chain.js';

/**
 * The chain of the RPC URL a connection is on (Ethereum http, Solana http, the Ethereum websocket), driven by each
 * attempt to connect: each attempt's own answer, replayed once it has one. A new attempt has no chain until its RPC
 * URL answers, so an RPC URL found on another chain is asked again each time the connection checks it again.
 *
 * @param attempt$ The RPC URL of each attempt to connect, as each starts.
 * @param probe The connection's probe.
 * @param ask Asks an RPC URL for its chain: its `eth_chainId`, or its genesis hash.
 * @returns The connection's chain.
 */
export const rpcChain = (
    attempt$: Observable<string>,
    probe: Pick<ConnectionProbeMachine, 'state$'>,
    ask: (url: string) => Observable<string>
): ConnectionChain =>
    attempt$.pipe(
        map((url) => chainOfRpcUrl$(url, probe, ask).pipe(shareReplay({ bufferSize: 1, refCount: true }))),
        shareReplay(1),
        switchMap((chainOfAttempt$) => chainOfAttempt$)
    );

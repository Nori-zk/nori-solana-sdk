import { type Observable } from 'rxjs';
import { type ConnectionProbeMachine } from '../probe/connectionProbe.impl.js';
import { chainOfRpcUrl$, chainPerAttempt, type ConnectionChain } from './chain.js';

/**
 * The chain of the RPC URL a connection is on (Ethereum http, Solana http, the Ethereum websocket), driven by each
 * attempt to connect (`chainPerAttempt`): each attempt's own answer, replayed once it has one. A new attempt has no
 * chain until its RPC URL answers, so an RPC URL found on another chain is asked again each time the connection
 * checks it again.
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
): ConnectionChain => chainPerAttempt(attempt$, (url) => chainOfRpcUrl$(url, probe, ask)).chain$;

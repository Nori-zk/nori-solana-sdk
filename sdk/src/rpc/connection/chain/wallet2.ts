import { distinctUntilChanged, map, merge, type Observable, share, switchMap, take, takeUntil } from 'rxjs';
import { type ConnectionProbeMachine } from '../probe/connectionProbe.impl2.js';
import { type ChainOn, rpcUrlChain$, chainPerAttempt, type ChainPerAttempt } from './chain2.js';

/** The wallet of an attempt to connect: its id and the name the connection gives it (its `uri`). */
export interface WalletAttempt {
    id: string;
    uri: string;
}

/** What a wallet's chain is made from. */
export interface WalletChainSources {
    /** The wallet of each attempt to connect, as each starts: its id and the name the connection gives it (its `uri`). */
    attempt$: Observable<WalletAttempt>;
    /** The wallet connection's running probe, once it exists. */
    probe$: Observable<ConnectionProbeMachine>;
    /** A wallet's chain, once. */
    ask: (id: string) => Observable<string>;
    /** Each chain a wallet changes to, as the wallet tells it. */
    chainChanged$: (id: string) => Observable<string>;
    /** Each chain a switch request of ours moved a wallet to. */
    switched$: (id: string) => Observable<string>;
}

/** Whether two values of a chain are the same chain; a failed ask is never the same as anything. */
const sameChain = (last: ChainOn, next: ChainOn): boolean => 'chain' in last && 'chain' in next && last.chain === next.chain;

/**
 * The chain of the wallet of one attempt to connect: asked each time the probe passes until it answers, as an RPC
 * URL's is, and each chain change and each switch of ours that succeeds. Once the wallet's chain is heard from a
 * change or a switch, the ask stops, so an answer sent before the change cannot follow it. Our switch and the
 * change a browser wallet sends for it are one change: the chain the wallet is already on is never a change.
 *
 * @param sources What the chain is made from.
 * @param wallet The attempt's wallet and the name the connection gives it.
 * @returns The wallet's chain during the attempt, as it changes.
 */
const walletAttemptChain$ = (sources: WalletChainSources, { id, uri }: WalletAttempt): Observable<ChainOn> => {
    const heard$ = merge(sources.chainChanged$(id), sources.switched$(id)).pipe(
        map((chain): ChainOn => ({ uri, chain })),
        share()
    );
    const asked$ = sources.probe$.pipe(
        take(1),
        switchMap((probe) => rpcUrlChain$(uri, probe, () => sources.ask(id))),
        takeUntil(heard$)
    );
    return merge(asked$, heard$).pipe(distinctUntilChanged(sameChain));
};

/**
 * A wallet's chain, driven by each attempt to connect (`chainPerAttempt`), as an RPC URL's is: a new attempt has no
 * chain until its wallet answers, so a failed ask is never replayed into the next attempt.
 *
 * @param sources What the chain is made from.
 * @returns
 *   - `chain$`: the chain of the current attempt.
 *   - `changes$`: each change within one attempt; a new attempt's first answer is never a change.
 */
export const walletChain = (sources: WalletChainSources): ChainPerAttempt =>
    chainPerAttempt(sources.attempt$, (wallet) => walletAttemptChain$(sources, wallet));

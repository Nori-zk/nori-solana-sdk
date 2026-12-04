import { catchError, distinctUntilChanged, map, merge, type Observable, of, shareReplay, switchMap } from 'rxjs';
import { messageOf } from '../../../utils/messageOf.js';
import { type ChainOn, type ConnectionChain } from './chain.js';

/** What the chosen Ethereum wallet's chain is made from. */
export interface WalletChainSources {
    /** The chosen wallet, as it changes. */
    chosen$: Observable<{ uuid: string; rdns: string }>;
    /** A wallet's `eth_chainId`, once. */
    ask: (uuid: string) => Observable<string>;
    /** Each chain a wallet's `chainChanged` names, in decimal. */
    chainChanged$: (uuid: string) => Observable<string>;
    /** Each chain a switch request of ours moved a wallet to. */
    switched$: (uuid: string) => Observable<string>;
}

/**
 * The chain of one wallet: asked once, then each `chainChanged`, and each switch of ours that succeeds. Our switch
 * and the `chainChanged` a browser wallet sends for it are one change: the chain the wallet is already on is never
 * a change.
 *
 * @param sources What the chain is made from.
 * @param uuid The wallet.
 * @param rdns The wallet's reverse-DNS id, which the connection names it by.
 * @returns The wallet's chain, as it changes.
 */
const chainOfWallet$ = (sources: WalletChainSources, uuid: string, rdns: string): Observable<ChainOn> =>
    merge(sources.ask(uuid), sources.chainChanged$(uuid), sources.switched$(uuid)).pipe(
        distinctUntilChanged(),
        map((chain): ChainOn => ({ url: rdns, chain })),
        catchError((error: unknown) => of<ChainOn>({ url: rdns, error: messageOf(error) }))
    );

/**
 * The chosen Ethereum wallet's chain, driven by the chosen wallet: each wallet's own chain, replayed once it has
 * one. On another wallet there is no chain until it answers.
 *
 * @param sources What the chain is made from.
 * @returns The chosen wallet's chain.
 */
export const walletChain = (sources: WalletChainSources): ConnectionChain =>
    sources.chosen$.pipe(
        distinctUntilChanged((last, next) => last.uuid === next.uuid),
        map(({ uuid, rdns }) => chainOfWallet$(sources, uuid, rdns).pipe(shareReplay({ bufferSize: 1, refCount: true }))),
        shareReplay(1),
        switchMap((chainOfWallet) => chainOfWallet)
    );

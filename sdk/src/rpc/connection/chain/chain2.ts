import {
    catchError,
    concatMap,
    endWith,
    filter,
    map,
    type Observable,
    of,
    share,
    shareReplay,
    skip,
    switchMap,
    take,
    takeUntil,
    takeWhile,
} from 'rxjs';
import { type NodeData, type NodeName, type StateUnion } from '@yaw-rx/ystate';
import { messageOf } from '../../../utils/messageOf.js';
import { type ConnectionProbeMachine } from '../probe/connectionProbe.impl2.js';
import { isNode, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';

/** The chain the RPC URL or wallet a connection is on answered. */
export interface ChainFound {
    uri: string;
    chain: string;
}

/** Why the RPC URL or wallet a connection is on could not be asked its chain. */
export interface ChainNotFound {
    uri: string;
    error: string;
}

/** The chain of the RPC URL or wallet a connection is on, or why it could not be asked: what its chain subject holds. */
export type ChainOn = ChainFound | ChainNotFound;

/**
 * A connection's chain: driven by the RPC URL or wallet it is on; replays its value now, then each change. On
 * another RPC URL or wallet there is no value until that one answers.
 */
export type ConnectionChain = Observable<ChainOn>;

/**
 * The chain of what a connection is on now, once it has one.
 *
 * @param chain$ The connection's chain.
 * @returns The chain, once.
 */
export const currentChain$ = (chain$: ConnectionChain): Observable<ChainOn> => chain$.pipe(take(1));

/**
 * Each change of a connection's chain from now on.
 *
 * @param chain$ The connection's chain.
 * @returns Each change.
 */
export const chainChanges$ = (chain$: ConnectionChain): Observable<ChainOn> => chain$.pipe(skip(1));

/**
 * Each change of a connection's chain after each entry into `node`.
 *
 * @param state$ The connection machine's states.
 * @param node The node.
 * @param chain$ The connection's chain.
 * @returns Each change, per entry into `node`.
 */
export const chainChangesIn$ = <TNodes extends Record<string, NodeData>>(
    state$: Observable<StateUnion<TNodes>>,
    node: NodeName<TNodes>,
    chain$: ConnectionChain
): Observable<ChainOn> => runOnceOnEntry$(state$, node, () => chainChanges$(chain$));

/**
 * Whether a chain subject's value is a chain the RPC URL or wallet answered.
 *
 * @param on The chain subject's value.
 * @returns `true` when it answered.
 */
export const isChainFound = (on: ChainOn) => 'chain' in on;

/**
 * Whether a chain found is the expected chain.
 *
 * @param found The chain found.
 * @param expectedChain The chain the connection should be on.
 * @returns `true` on the expected chain.
 */
export const onChain = (found: ChainFound, expectedChain: string): boolean => found.chain === expectedChain;

/**
 * Whether a chain found is a chain other than the expected one.
 *
 * @param found The chain found.
 * @param expectedChain The chain the connection should be on.
 * @returns `true` on another chain.
 */
export const onOtherChain = (found: ChainFound, expectedChain: string): boolean => found.chain !== expectedChain;

/**
 * One ask of a chain, its failure as a value.
 *
 * @param ask Asks the RPC URL or the wallet for its chain.
 * @param uri The URI of the RPC URL or the wallet.
 * @returns The chain, or why it could not tell, once.
 */
const askedChain$ = (ask: (uri: string) => Observable<string>, uri: string): Observable<ChainOn> =>
    ask(uri).pipe(
        map((chain): ChainOn => ({ uri, chain })),
        catchError((error: unknown): Observable<ChainOn> => of({ uri, error: messageOf(error) }))
    );

/**
 * The chain an RPC URL (http, or a websocket that can be asked its chain) or a wallet answers when asked: asked each
 * time the probe passes there, until it answers.
 *
 * @param uri The URI of the RPC URL or the wallet, which the connection names it by.
 * @param probe The connection's probe.
 * @param ask Asks the RPC URL or the wallet for its chain.
 * @returns Each answer until the first that tells the chain.
 */
export const rpcUrlChain$ = (
    uri: string,
    probe: ConnectionProbeMachine,
    ask: (uri: string) => Observable<string>
): Observable<ChainOn> =>
    probe.state$.pipe(
        filter(isNode('connected')),
        concatMap(() => askedChain$(ask, uri)),
        takeWhile((on) => 'error' in on, true)
    );

/** A connection's chain driven by its attempts to connect (`chainPerAttempt`). */
export interface ChainPerAttempt {
    /** The chain of the current attempt. */
    chain$: ConnectionChain;
    /**
     * Each change within one attempt, after the value a subscriber joins it at; a new attempt's first value is never
     * a change.
     */
    changes$: Observable<ChainOn>;
}

/**
 * A connection's chain driven by its attempts to connect: each attempt's own chain, replayed while the attempt lasts.
 * An attempt's chain stays connected from its first subscriber until the next attempt starts or the attempts end, so
 * the machine moving between nodes, which drops and makes every edge's subscription, neither restarts it nor loses
 * what it heard. A new attempt has no chain until its own has a value.
 *
 * @param attempt$ Each attempt to connect, as it starts.
 * @param chainOfAttempt The chain during one attempt.
 * @returns The chain of the current attempt and each change within one attempt.
 */
export const chainPerAttempt = <TAttempt>(
    attempt$: Observable<TAttempt>,
    chainOfAttempt: (attempt: TAttempt) => Observable<ChainOn>
): ChainPerAttempt => {
    const attempts$ = attempt$.pipe(share());
    const chainOfEachAttempt$ = attempts$.pipe(
        map((attempt) => chainOfAttempt(attempt).pipe(takeUntil(attempts$.pipe(endWith(undefined))), shareReplay(1))),
        shareReplay(1)
    );
    return {
        chain$: chainOfEachAttempt$.pipe(switchMap((chainOfThisAttempt$) => chainOfThisAttempt$)),
        changes$: chainOfEachAttempt$.pipe(switchMap((chainOfThisAttempt$) => chainOfThisAttempt$.pipe(skip(1)))),
    };
};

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
import { atNode, type GraphState, requestOnEntry$ } from '../../../utils/machines.js';
import { messageOf } from '../../../utils/messageOf.js';
import { type ConnectionProbeMachine } from '../probe/connectionProbe.impl.js';

/** The chain of the RPC URL or wallet a connection is on, or why it could not be asked: what its chain subject holds. */
export type ChainOn = { url: string; chain: string } | { url: string; error: string };

/**
 * A connection's chain: driven by the RPC URL or wallet it is on; replays its value now, then each change. On
 * another RPC URL or wallet there is no value until that one answers.
 */
export type ConnectionChain = Observable<ChainOn>;

/** What a connection's chain check found against the expected chain. */
export type ChainCheckOutcome =
    | { outcome: 'onExpectedNetwork'; url: string; checkedAt: number }
    | { outcome: 'onOtherNetwork'; url: string; found: string; expected: string }
    | { outcome: 'failed'; url: string; error: string };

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
export const chainChangesIn$ = (state$: Observable<GraphState>, node: string, chain$: ConnectionChain): Observable<ChainOn> =>
    requestOnEntry$(state$, node, () => chainChanges$(chain$));

/**
 * Whether a chain subject's value is the expected chain.
 *
 * @param on The chain subject's value.
 * @param expectedChain The chain the connection should be on.
 * @returns `true` on the expected chain.
 */
export const onChain = (on: ChainOn, expectedChain: string): on is { url: string; chain: string } =>
    'chain' in on && on.chain === expectedChain;

/**
 * Whether a chain subject's value is a chain other than the expected one.
 *
 * @param on The chain subject's value.
 * @param expectedChain The chain the connection should be on.
 * @returns `true` on another chain.
 */
export const onOtherChain = (on: ChainOn, expectedChain: string): on is { url: string; chain: string } =>
    'chain' in on && on.chain !== expectedChain;

/**
 * One ask of a chain, its failure as a value.
 *
 * @param ask Asks the RPC URL for its chain.
 * @param url The RPC URL.
 * @returns The chain, or why it could not tell, once.
 */
const askedChain$ = (ask: (url: string) => Observable<string>, url: string): Observable<ChainOn> =>
    ask(url).pipe(
        map((chain): ChainOn => ({ url, chain })),
        catchError((error: unknown) => of<ChainOn>({ url, error: messageOf(error) }))
    );

/**
 * The chain an RPC URL (http, the Ethereum websocket) or a wallet answers when asked: asked each time the probe
 * passes there, until it answers.
 *
 * @param url The RPC URL, or the wallet's name, which the connection names it by.
 * @param probe The connection's probe.
 * @param ask Asks the RPC URL or the wallet for its chain.
 * @returns Each answer until the first that tells the chain.
 */
export const chainOfRpcUrl$ = (
    url: string,
    probe: Pick<ConnectionProbeMachine, 'state$'>,
    ask: (url: string) => Observable<string>
): Observable<ChainOn> =>
    probe.state$.pipe(
        filter(atNode('connected')),
        concatMap(() => askedChain$(ask, url)),
        takeWhile((on) => 'error' in on, true)
    );

/**
 * A connection's chain driven by its attempts to connect: each attempt's own chain, replayed while the attempt lasts.
 * An attempt's chain stays connected from its first subscriber until the next attempt starts or the attempts end, so
 * the machine moving between nodes, which drops and makes every edge's subscription, neither restarts it nor loses
 * what it heard. A new attempt has no chain until its own has a value.
 *
 * @param attempt$ Each attempt to connect, as it starts.
 * @param chainOfAttempt The chain during one attempt.
 * @returns
 *   - `chain$`: the chain of the current attempt.
 *   - `changes$`: each change within one attempt, after the value a subscriber joins it at; a new attempt's first
 *     value is never a change.
 */
export const chainPerAttempt = <TAttempt>(
    attempt$: Observable<TAttempt>,
    chainOfAttempt: (attempt: TAttempt) => Observable<ChainOn>
): { chain$: ConnectionChain; changes$: Observable<ChainOn> } => {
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

/**
 * The chain check now: the chain of what the connection is on, once known, against the expected chain.
 *
 * @param chain$ The connection's chain.
 * @param expectedChain The chain the connection should be on.
 * @returns What the check found, once.
 */
export const chainCheck$ = (chain$: ConnectionChain, expectedChain: string): Observable<ChainCheckOutcome> =>
    currentChain$(chain$).pipe(
        map(
            (on): ChainCheckOutcome =>
                'error' in on
                    ? { outcome: 'failed', url: on.url, error: on.error }
                    : on.chain !== expectedChain
                      ? { outcome: 'onOtherNetwork', url: on.url, found: on.chain, expected: expectedChain }
                      : { outcome: 'onExpectedNetwork', url: on.url, checkedAt: Date.now() }
        )
    );

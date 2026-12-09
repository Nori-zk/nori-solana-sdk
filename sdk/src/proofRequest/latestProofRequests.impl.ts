import { type ResolveNodeData } from '@yaw-rx/ystate';
import {
    concat,
    defaultIfEmpty,
    defer,
    EMPTY,
    filter,
    finalize,
    ignoreElements,
    map,
    merge,
    type Observable,
    ReplaySubject,
    shareReplay,
    Subject,
    switchMap,
    take,
    takeLast,
    takeUntil,
    takeWhile,
    tap,
    timer,
} from 'rxjs';
import { type ConnectedReadClients } from './connectedRead.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { fetchProofRequestHistoryPage$, type ProofRequestHistoryAddresses } from './fetchProofRequestHistory.js';
import { type ProofRequestsByTargetQuery } from '../rpc/eth/proofRequestsByTarget.js';
import {
    dueOn,
    movedOn,
    type ReadMachineMove,
    type ReadRetryBackoff,
    readMachineMoves$,
    readMachineTransitions,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { positionReached$ } from '../chains/chainClock.impl.js';
import { type StartedMachine } from '../utils/machines.js';
import { LatestProofRequestsGraph } from './latestProofRequests.js';
import { NewestProofRequestsGraph, type NewestProofRequestsState } from './newestProofRequests.js';
import { isNode } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions } from '@yaw-rx/ystate/operators';

export interface LatestProofRequestsQuery extends Pick<
    ProofRequestsByTargetQuery,
    'target' | 'fromBlock' | 'maxBlockRangePerQuery'
> {
    /** How many of the newest requests to keep in view. */
    count: number;
}

/** The newest requests, and the block of the oldest one (the clock's block when there are none). */
type NewestRequests = ResolveNodeData<typeof LatestProofRequestsGraph.nodes, 'current'>;

/**
 * A move of the read machine, with the view on screen before it when the
 * move was a refresh that found requests missing from it (`undefined`
 * otherwise).
 */
type FollowedMove = { move: ReadMachineMove<NewestProofRequestsState>; requestsMissingFrom: NewestRequests | undefined };

/**
 * The requests a state of the read machine holds: its own data, without
 * what the read adds to it.
 *
 * @param data The state's data.
 * @returns The newest requests it holds.
 */
const newestRequestsOf = (data: NewestRequests): NewestRequests => ({
    target: data.target,
    view: data.view,
    oldestBlock: data.oldestBlock,
});

/**
 * Starts a live view of a submitting address's newest `count` proof
 * requests, newest first, reading through both connections. It refreshes
 * every `pollIntervalMs` and on every `recheckTrigger$` emission.
 *
 * The reads are a read machine it owns (`NewestProofRequestsGraph`), as the
 * clock owns its sample: the view moves as its read machine moves, and
 * decides itself whether a refresh lost a request to a reorg. When one did,
 * it loads everything again from `fromBlock` through a new read machine,
 * keeping the view on screen (`requestDroppedByReorg`). Each read reads up to
 * the block Ethereum's clock says the node has (`positionReachedAt`).
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines and clocks.
 * @param addresses The queue and program addresses.
 * @param query The submitting address, lowest block and view size.
 * @param pollIntervalMs The delay between refreshes in ms (default: 15000).
 * @param recheckTrigger$ An extra refresh signal, e.g. bridge state changes from the websocket.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads may go through, and which first (default: any transport in
 *   the configurer's order). It reads logs over many block ranges, heavy for whichever transport carries them, so an
 *   app reading through a user's wallet may keep it off the wallet with `{ only: ['http', 'websocket'] }`.
 * @returns The running machine; its states carry the view. Its members and controls:
 *   - `readMachine$`: the read machine it follows, the first and then each one a reorg starts; it completes once
 *     the machine stops following read machines.
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `stop()`: stops the machine and the read machine it follows.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export function createLatestProofRequestsMachine(
    connections: ChainConnections,
    addresses: ProofRequestHistoryAddresses,
    query: LatestProofRequestsQuery,
    pollIntervalMs = 15_000,
    recheckTrigger$: Observable<unknown> = EMPTY,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) {
    const retry$ = new Subject<void>();
    const stop$ = new Subject<void>();
    // The read machine the view follows: the first, then each one a reorg starts.
    const readMachine$ = new ReplaySubject<StartedMachine<NewestProofRequestsState>>(1);

    // The newest block the node is known to have, on Ethereum's clock, once it has a sample.
    const ethereumBlock$ = connections.ethereum.clock$.pipe(
        switchMap((clock) => positionReached$(clock)),
        take(1)
    );

    /**
     * Reads the newest `count` requests from `fromBlock` up to the block Ethereum's clock says the node has.
     *
     * @param clients The clients to read through.
     * @param target The submitting address.
     * @param fromBlock The lowest block to read from.
     * @returns The newest requests and the block of the oldest one, once.
     */
    const readNewest$ = (clients: ConnectedReadClients, target: string, fromBlock: number): Observable<NewestRequests> =>
        ethereumBlock$.pipe(
            switchMap((toBlock) =>
                fetchProofRequestHistoryPage$(clients, addresses, {
                    target,
                    fromBlock,
                    toBlock,
                    order: 'desc',
                    pageSize: query.count,
                    maxBlockRangePerQuery: query.maxBlockRangePerQuery,
                }).pipe(
                    map(({ entries }) => ({
                        target,
                        view: entries,
                        oldestBlock: entries.length > 0 ? entries[entries.length - 1].blockNumber : toBlock,
                    }))
                )
            )
        );

    /**
     * A request the view showed is gone, so a reorg removed it: one not read
     * again that the new view still reaches (it is not full, or the request
     * is newer than its oldest). One pushed out by newer requests is not gone.
     */
    const requestsMissing = (value: NewestRequests, previous: NewestRequests) => {
        const read = new Set(value.view.map(({ requestId }) => requestId));
        // The view is newest first: its last request is its oldest.
        const oldestRead = value.view.length < query.count ? undefined : value.view[value.view.length - 1].requestId;
        return previous.view.some(
            ({ requestId }) => !read.has(requestId) && (oldestRead === undefined || requestId > oldestRead)
        );
    };

    /**
     * One read machine, loading from `fromBlock` with `view` on screen: its
     * moves, each with the requests on screen before it and whether a refresh
     * lost one of them. The refresh that lost one is its last move, and a new
     * read machine then loads again, with the view on screen before that
     * refresh.
     *
     * @param view The requests on screen while it loads.
     * @returns Its moves, then the next read machine's.
     */
    const movesFrom$ = (view: NewestRequests): Observable<FollowedMove> =>
        defer(() => {
            const loading = { ...view, failedReads: 0 };
            const readMachine = startReadThroughConnectionsMachine(NewestProofRequestsGraph, {
                connections,
                // A load reads from `fromBlock`; a refresh from the oldest block of the view it holds.
                read: (clients, previous, node) =>
                    readNewest$(clients, previous.target, node === 'loading' ? query.fromBlock : previous.oldestBlock),
                refreshOn: () => dueOn(merge(timer(pollIntervalMs), recheckTrigger$)),
                kind: 'logs',
                transportSupport,
                backoff,
                start: { node: 'loading', data: loading },
            });
            readMachine$.next(readMachine);
            const followed$ = readMachineMoves$(readMachine, { node: 'loading', data: loading }).pipe(
                map((move): FollowedMove => {
                    const { left, state } = move;
                    if (movedOn(move, 'valueArrived') && left.node === 'refreshing' && state.node === 'current') {
                        const onScreen = newestRequestsOf(left.data);
                        return { move, requestsMissingFrom: requestsMissing(state.data, onScreen) ? onScreen : undefined };
                    }
                    return { move, requestsMissingFrom: undefined };
                }),
                takeWhile((followed) => followed.requestsMissingFrom === undefined, true),
                // Replayed, so the next read machine starts from this one's last move once its moves end.
                shareReplay(1)
            );
            // The controls reach this read machine until it is no longer followed.
            const controls$ = merge(
                retry$.pipe(tap(() => readMachine.retry())),
                stop$.pipe(tap(() => readMachine.stop()))
            ).pipe(ignoreElements(), takeUntil(followed$.pipe(ignoreElements(), defaultIfEmpty(true))));
            // After the refresh that lost a request, a new read machine loads with the view on screen before it.
            const next$ = followed$.pipe(
                takeLast(1),
                switchMap(({ requestsMissingFrom }) => (requestsMissingFrom === undefined ? EMPTY : movesFrom$(requestsMissingFrom)))
            );
            return concat(merge(followed$, controls$).pipe(finalize(() => readMachine.stop())), next$);
        });

    // The read machines' moves, kept while the view moves on them; once it stops following them, no read machine
    // comes again.
    const followed$ = movesFrom$({ target: query.target, view: [], oldestBlock: 0 }).pipe(
        finalize(() => readMachine$.complete()),
        heldAcrossTransitions()
    );
    const moves$ = followed$.pipe(map(({ move }) => move));

    const machine = LatestProofRequestsGraph.implement({
        ...readMachineTransitions<NewestRequests>(moves$),
        valueArrived: {
            $: () =>
                followed$.pipe(
                    filter(({ move, requestsMissingFrom }) => movedOn(move, 'valueArrived') && requestsMissingFrom === undefined),
                    map(({ move }) => move.state),
                    filter(isNode('current')),
                    map(({ data }) => newestRequestsOf(data))
                ),
            next: (value: NewestRequests) => value,
        },
        // A request in the view has gone: load everything again from `fromBlock`, keeping the view on screen.
        requestsMissing: {
            $: () =>
                followed$.pipe(
                    map(({ requestsMissingFrom }) => requestsMissingFrom),
                    filter((onScreen): onScreen is NewestRequests => onScreen !== undefined)
                ),
            next: (onScreen: NewestRequests) => ({ ...onScreen, failedReads: 0 }),
        },
    })
        .close()
        .start('loading', undefined, { loading: { target: query.target, view: [], oldestBlock: 0, failedReads: 0 } });

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = machine;
    return Object.assign(machine, {
        readMachine$: readMachine$.asObservable(),
        retry: () => retry$.next(),
        stop: () => {
            stop();
            stop$.next();
        },
    });
}

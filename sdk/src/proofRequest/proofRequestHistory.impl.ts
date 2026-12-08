import { type ResolveNodeData } from '@yaw-rx/ystate';
import { filter, finalize, map, NEVER, Subject } from 'rxjs';
import { type ProofRequestConnections } from './connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { fetchProofRequestHistoryPage$, type ProofRequestHistoryAddresses } from './fetchProofRequestHistory.js';
import { type ProofRequestsByTargetQuery } from '../rpc/eth/proofRequestsByTarget.js';
import {
    dueOn,
    movedOn,
    type ReadRetryBackoff,
    readMachineMoves$,
    readMachineTransitions,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { atNode, heldAcrossMoves, withOutcome } from '../utils/machines.js';
import { ProofRequestHistoryGraph } from './proofRequestHistory.js';
import { ProofRequestHistoryPagesGraph } from './proofRequestHistoryPages.js';

/** The submitting address, block range, order and page size of a paged history. */
export type ProofRequestHistoryQuery = Omit<
    ProofRequestsByTargetQuery,
    'after'
>;

/** The requests loaded so far, and where the next page starts (none once the block range is exhausted). */
type LoadedRequests = ResolveNodeData<typeof ProofRequestHistoryGraph.nodes, 'current'>;

/**
 * Where a page read takes the history: the transition it moves on, with the
 * data of the node it leads to.
 */
type Arrival =
    | { outcome: 'valueArrived'; data: LoadedRequests }
    | { outcome: 'lastPageArrived'; data: ResolveNodeData<typeof ProofRequestHistoryGraph.nodes, 'allLoaded'> };

/** The page that exhausts the block range leaves no cursor. */
const lastPage = ({ cursor }: LoadedRequests) => cursor === undefined;

/**
 * Where a page read takes the history: `allLoaded` once the page was the
 * last, otherwise the requests loaded so far.
 *
 * @param loaded The requests loaded so far, with the page read.
 * @returns The transition, and the data of the node it leads to.
 */
const arrivalOf = (loaded: LoadedRequests): Arrival =>
    lastPage(loaded)
        ? { outcome: 'lastPageArrived', data: { target: loaded.target, loaded: loaded.loaded } }
        : { outcome: 'valueArrived', data: loaded };

/**
 * Starts a paged history of a submitting address's proof requests, reading
 * through both connections. The first page loads at once; each `loadMore()`
 * loads the next.
 *
 * The page reads are a read machine it owns (`ProofRequestHistoryPagesGraph`),
 * as the clock owns its sample: the history moves as its read machine moves,
 * and decides itself whether each page read was the last (`arrivalOf`).
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param addresses The queue and program addresses.
 * @param query The submitting address, block range, order and page size.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its reads may go through, and which first (default: any transport in
 *   the configurer's order). Each page reads logs over many block ranges, heavy for whichever transport carries
 *   them, so an app reading through a user's wallet may keep it off the wallet with `{ only: ['http', 'websocket'] }`.
 * @returns The running machine; its states carry every entry loaded so far. Its members and controls:
 *   - `readMachine`: the page read machine it owns.
 *   - `loadMore()`: loads the next page, while holding the requests loaded so far.
 *   - `retry()`: reads the failed page again now, without waiting.
 *   - `close()`: closes the read machine, which moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export function createProofRequestHistoryMachine(
    connections: ProofRequestConnections,
    addresses: ProofRequestHistoryAddresses,
    query: ProofRequestHistoryQuery,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) {
    const loadMore$ = new Subject<void>();
    // The submitting address is its starting data.
    const start: LoadedRequests & { failedReads: number } = { target: query.target, loaded: [], cursor: undefined, failedReads: 0 };

    const readMachine = startReadThroughConnectionsMachine(ProofRequestHistoryPagesGraph, {
        connections,
        // The page after the cursor held, appended to the requests loaded so far.
        read: (clients, { target, loaded, cursor }) =>
            fetchProofRequestHistoryPage$(clients, addresses, { ...query, target, after: cursor }).pipe(
                map((page) => ({
                    target,
                    loaded: [...loaded, ...page.entries],
                    cursor: page.done ? undefined : page.cursor,
                }))
            ),
        // No page is read after the last.
        refreshOn: (loaded) => (lastPage(loaded) ? dueOn(NEVER) : dueOn(loadMore$)),
        kind: 'logs',
        transportSupport,
        backoff,
        start: { node: 'loading', data: start },
    });

    // The read machine's moves, kept while the history moves on them, and the read machine closed once the
    // history stops following it.
    const moves$ = readMachineMoves$(readMachine, { node: 'loading', data: start }).pipe(
        finalize(() => readMachine.close()),
        heldAcrossMoves()
    );
    // Where each page read takes the history.
    const arrived$ = moves$.pipe(
        filter((move) => movedOn(move, 'valueArrived')),
        map(({ state }) => state),
        filter(atNode('current')),
        map(({ data }) => arrivalOf(data))
    );

    const machine = ProofRequestHistoryGraph.implement({
        ...readMachineTransitions<LoadedRequests>(moves$),
        valueArrived: {
            $: () => withOutcome(arrived$, 'valueArrived'),
            next: ({ data }) => data,
        },
        lastPageArrived: {
            $: () => withOutcome(arrived$, 'lastPageArrived'),
            next: ({ data }) => data,
        },
    })
        .close()
        .start('loading', undefined, { loading: start });

    return Object.assign(machine, {
        readMachine,
        loadMore: () => loadMore$.next(),
        retry: () => readMachine.retry(),
        close: () => readMachine.close(),
    });
}

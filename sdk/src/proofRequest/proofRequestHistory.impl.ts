import { type ResolveNodeData } from '@yaw-rx/ystate';
import { filter, finalize, map, NEVER, Subject } from 'rxjs';
import { type ChainConnections } from '../rpc/connection/connections.js';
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
import { ProofRequestHistoryGraph } from './proofRequestHistory.js';
import { ProofRequestHistoryPagesGraph } from './proofRequestHistoryPages.js';
import { isNode } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions } from '@yaw-rx/ystate/operators';

/** The submitting address, block range, order and page size of a paged history. */
export type ProofRequestHistoryQuery = Omit<
    ProofRequestsByTargetQuery,
    'after'
>;

/** The requests loaded so far, and where the next page starts (none once the block range is exhausted). */
type LoadedRequests = ResolveNodeData<typeof ProofRequestHistoryGraph.nodes, 'current'>;

/** The page that exhausts the block range leaves no cursor. */
const lastPage = ({ cursor }: LoadedRequests) => cursor === undefined;

/**
 * Starts a paged history of a submitting address's proof requests, reading
 * through both connections. The first page loads at once; each `loadMore()`
 * loads the next.
 *
 * The page reads are a read machine it owns (`ProofRequestHistoryPagesGraph`),
 * as the clock owns its sample: the history moves as its read machine moves,
 * and its own transitions decide whether each page read was the last
 * (`lastPage`).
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
 *   - `stop()`: stops the machine and its read machine.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export function createProofRequestHistoryMachine(
    connections: ChainConnections,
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

    // The read machine's moves, kept while the history moves on them, and the read machine stopped once the
    // history stops following it.
    const moves$ = readMachineMoves$(readMachine, { node: 'loading', data: start }).pipe(
        finalize(() => readMachine.stop()),
        heldAcrossTransitions()
    );
    // The requests loaded so far as each page read finds them: the read machine's `current` data.
    const arrived$ = moves$.pipe(
        filter((move) => movedOn(move, 'valueArrived')),
        map(({ state }) => state),
        filter(isNode('current')),
        map(({ data }): LoadedRequests => data)
    );

    const machine = ProofRequestHistoryGraph.implement({
        ...readMachineTransitions<LoadedRequests>(moves$),
        // A page that was not the last: the requests loaded so far.
        valueArrived: {
            $: () => arrived$.pipe(filter((loaded) => !lastPage(loaded))),
            next: (loaded) => loaded,
        },
        // The last page: every request loaded.
        lastPageArrived: {
            $: () => arrived$.pipe(filter(lastPage)),
            next: ({ target, loaded }) => ({ target, loaded }),
        },
    })
        .close()
        .start('loading', undefined, { loading: start });

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = machine;
    return Object.assign(machine, {
        readMachine,
        loadMore: () => loadMore$.next(),
        retry: () => readMachine.retry(),
        stop: () => {
            stop();
            readMachine.stop();
        },
    });
}

import { define, type RunningMachineSet } from '@yaw-rx/ystate';
import { nodeDataOnEntry$, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';
import { BehaviorSubject, defer, filter, finalize, map, merge, NEVER, type Observable, ReplaySubject, take, tap } from 'rxjs';
import { type ConnectedReadClients, type RpcConnection } from '../../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../../rpc/connection/apiMethodTransportSupport.js';
import { type ChainConnections } from '../../rpc/connection/connections.js';
import { readThroughConnectionsOf } from '../../rpc/connection/operations/readThroughConnections.js';
import {
    dueOn,
    type ReadRetryBackoff,
    readMachineValues$,
    startReadThroughConnectionsMachine,
} from '../../rpc/connection/operations/readThroughConnections.impl.js';
import { type ArcStore, type ArcStoreQueryValue } from '../../utils/arcStore.js';
import { currentNode$ } from '../../utils/machines.js';
import { ProofQueueFetcherGraph } from './proofQueueFetcher.js';

/** A range of request ids, batch numbers or blocks, from `from` up to `to` (not included). */
export interface ProofQueueRange {
    /** The first id, batch number or block. */
    from: bigint;
    /** One past the last. */
    to: bigint;
}

/** The range a proof queue fetcher reads, how it reads it, and where what it reads goes. */
export interface ProofQueueFetcherOptions<TValue, TIdentity, TQueries extends Record<string, ArcStoreQueryValue>> {
    /** The two chains, with their running connectivity machines. */
    connections: ChainConnections;
    /** The range to read. */
    range: ProofQueueRange;
    /** Reads one segment, from `from` up to `to` (not included), with the fetcher's RPC method. */
    readSegment: (clients: ConnectedReadClients, from: bigint, to: bigint) => Observable<TValue[]>;
    /** How many ids, batch numbers or blocks one call of the RPC method may cover, from that method's config. */
    segmentSize: bigint;
    /** The store what is read goes into. */
    store: ArcStore<TValue, TIdentity, TQueries>;
    /** Whether Ethereum's calls or logs order applies. */
    kind: 'calls' | 'logs';
    /** The chains the reads go through, or the one transport they need. */
    needs: RpcConnection[];
    /** Which transports the reads may go through, and which first (default: any transport in the configurer's order). */
    transportSupport?: ApiMethodTransportSupport;
    /** How long a failed read of a segment waits before reading again. */
    backoff?: ReadRetryBackoff;
}

/**
 * Starts a proof queue fetcher made for one range, in `nothingRead`. It reads the range in segments of
 * `segmentSize`, one after another, from the start of the range to its end. Each segment is read by a read-through
 * machine, which waits for the connections and retries until the read is satisfied. As each segment lands, what it
 * read goes into the store and is added to the fetcher's list.
 *
 * For example, made for the range 30 to 40 with a `segmentSize` of 4, it reads 30 to 34, then 34 to 38, then 38 to
 * 40, and is then `allRead`.
 *
 * @param options The range, how it is read, and where what is read goes.
 * @returns The running machine, with:
 *   - `read$`: everything read so far, starting empty, with each segment added as it lands.
 *   - `stop()`: stops the machine and the read of the segment it is on.
 */
export function createProofQueueFetcherMachine<TValue, TIdentity, TQueries extends Record<string, ArcStoreQueryValue>>(
    options: ProofQueueFetcherOptions<TValue, TIdentity, TQueries>
) {
    const { connections, range, readSegment, segmentSize, store, kind, needs, transportSupport, backoff } = options;
    // A segment's read-through holds only how many results it found. The results go into the store and the list as
    // the read lands, never into the read-through's node data.
    const SegmentGraph = define(readThroughConnectionsOf({ resultCount: 0 }));

    const started$ = new ReplaySubject<
        RunningMachineSet<typeof ProofQueueFetcherGraph.nodes, typeof ProofQueueFetcherGraph.edges>
    >(1);
    const state$ = currentNode$(started$);
    const read$ = new BehaviorSubject<readonly TValue[]>([]);

    /**
     * The segment that starts at `from`: `segmentSize` long, or shorter where the range ends first.
     *
     * @param from Where the segment starts.
     * @returns The segment.
     */
    const segmentFrom = (from: bigint): ProofQueueRange => ({
        from,
        to: range.to - from > segmentSize ? from + segmentSize : range.to,
    });

    /**
     * Whether the range goes on after a segment.
     *
     * @param segment The segment that landed.
     * @returns `true` when the range ends after it.
     */
    const isMoreToReadAfter = (segment: ProofQueueRange): boolean => segment.to < range.to;

    // The segment read on each entry into `readingSegment`, once it lands. As the read lands, what it read goes into
    // the store and is added to the list.
    const segmentLanded$ = runOnceOnEntry$(state$, 'readingSegment', (segment) =>
        defer(() => {
            const segmentMachine = startReadThroughConnectionsMachine(SegmentGraph, {
                connections,
                read: (clients) =>
                    readSegment(clients, segment.from, segment.to).pipe(
                        tap((results) => {
                            store.put(results);
                            read$.next([...read$.value, ...results]);
                        }),
                        map((results) => ({ resultCount: results.length }))
                    ),
                refreshOn: () => dueOn(NEVER),
                kind,
                needs,
                transportSupport,
                backoff,
            });
            return readMachineValues$(segmentMachine).pipe(
                take(1),
                map(() => ({ from: segment.from, to: segment.to })),
                finalize(() => segmentMachine.stop())
            );
        })
    );

    const machine = ProofQueueFetcherGraph.implement({
        // The first segment, from the start of the range, or the next one, from where the last one ended.
        segmentStarted: {
            $: () =>
                merge(
                    nodeDataOnEntry$(state$, 'nothingRead').pipe(
                        filter(() => range.from < range.to),
                        map(() => segmentFrom(range.from))
                    ),
                    nodeDataOnEntry$(state$, 'moreToRead').pipe(map(({ from }) => segmentFrom(from)))
                ),
            next: (segment: ProofQueueRange) => segment,
        },
        // The range is empty, so there is nothing to read.
        rangeEmpty: {
            $: () => nodeDataOnEntry$(state$, 'nothingRead').pipe(filter(() => range.from >= range.to)),
            next: () => ({}),
        },
        // A segment landed and the range goes on.
        segmentLanded: {
            $: () =>
                segmentLanded$.pipe(
                    filter(isMoreToReadAfter),
                    map(({ to }) => ({ from: to }))
                ),
            next: (next: { from: bigint }) => next,
        },
        // The last segment landed.
        lastSegmentLanded: {
            $: () => segmentLanded$.pipe(filter((segment) => !isMoreToReadAfter(segment))),
            next: () => ({}),
        },
    })
        .close()
        .start('nothingRead');
    started$.next(machine);

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = machine;
    return Object.assign(machine, {
        read$: read$.asObservable(),
        stop: () => {
            stop();
            read$.complete();
        },
    });
}

/** A running proof queue fetcher, as `createProofQueueFetcherMachine` returns it. */
export type ProofQueueFetcherMachine<
    TValue,
    TIdentity,
    TQueries extends Record<string, ArcStoreQueryValue>,
> = ReturnType<typeof createProofQueueFetcherMachine<TValue, TIdentity, TQueries>>;

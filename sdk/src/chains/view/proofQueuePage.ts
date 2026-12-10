import {
    asapScheduler,
    auditTime,
    combineLatest,
    concat,
    debounceTime,
    defer,
    filter,
    finalize,
    from,
    map,
    merge,
    mergeMap,
    type Observable,
    of,
    pairwise,
    scan,
    shareReplay,
    switchMap,
    takeUntil,
} from 'rxjs';
import { type ProofRequestHistoryOrder } from '../../rpc/eth/proofRequestsByTarget.js';
import { type ArcStoreQueryValue } from '../../utils/arcStore.js';
import { proofQueueBufferedWindow$ } from './proofQueueBufferedWindow.js';
import { type ProofQueueFetcherMachine, type ProofQueueRange } from './proofQueueFetcher.impl.js';
import { type ProofQueueHead, proofQueueWindow$, type ProofQueueWindow } from './proofQueueWindow.js';

/** What a proof queue page shows and how it gets its rows. */
export interface ProofQueuePageOptions<TRow, TIdentity, TQueries extends Record<string, ArcStoreQueryValue>> {
    /** The head the page is counted against: the request head or the batch head. */
    head: ProofQueueHead;
    /** The page number, from 0. */
    pageNumber$: Observable<bigint>;
    /** How many rows a page shows. */
    pageSize$: Observable<bigint>;
    /** Oldest first (`'asc'`) or newest first (`'desc'`). */
    direction$: Observable<ProofRequestHistoryOrder>;
    /** How many ids beyond each edge of the page are kept fetched. */
    bufferSize$: Observable<bigint>;
    /** Starts a fetcher that reads the rows of the ids from `from` up to `to` (not included). */
    startFetcher: (range: ProofQueueRange) => ProofQueueFetcherMachine<TRow, TIdentity, TQueries>;
    /**
     * How long the head's moves are pooled before the rows they need are fetched, in milliseconds, counted from the
     * first move, so the rows are fetched however often the head moves.
     */
    headMovePoolingMs: number;
}

/** The page controls: page number, page size, direction and buffer size. */
type ProofQueuePageControls = [bigint, bigint, ProofRequestHistoryOrder, bigint];

/** One change of a proof queue page: the ids it shows, the ids it keeps fetched, and whether the controls caused it. */
interface ProofQueuePageChange {
    /** The ids the page shows. */
    pageIds: ProofQueueWindow;
    /** The ids the page keeps fetched: its own and the buffer beyond each edge. */
    bufferedIds: ProofQueueWindow;
    /** The controls the ids were worked out from. */
    controls: ProofQueuePageControls;
    /** Whether the controls changed, rather than the head moving. */
    isFromControls: boolean;
}

/** The rows a proof queue page keeps, in id order: slot `i` holds the row of id `bufferedIds.from + i`. */
interface ProofQueuePageSlots<TRow> {
    /** The change the slots were laid out for. */
    change: ProofQueuePageChange;
    /** One slot per id kept, in id order; a slot is empty until its row is fetched. */
    rows: (TRow | undefined)[];
}

/** Which kept ids have been fetched or are being fetched, and the ids to fetch now. */
interface ProofQueuePageFetchPlan {
    /** The kept ids fetched or being fetched. */
    fetchedIds: ProofQueueRange | undefined;
    /** The ids to fetch now. */
    idsToFetch: ProofQueueRange[];
}

/** The segment of rows a fetcher just read, in id order. */
interface FetchedProofQueuePageRows<TRow> {
    /** The id of the segment's first row. */
    firstId: bigint;
    /** The segment's rows, in id order from `firstId`. */
    rows: readonly TRow[];
}

/**
 * Whether two sets of ids share none.
 *
 * @param a One set of ids.
 * @param b The other.
 * @returns `true` when no id is in both.
 */
const isDisjoint = (a: ProofQueueRange, b: ProofQueueRange): boolean => a.to <= b.from || b.to <= a.from;

/**
 * The next fetch plan for a page change.
 *
 * - A change that shares no ids with what was fetched, such as a jump from page 1 to page 10000, fetches every id
 *   kept.
 * - A change from the controls fetches the ids kept on each side of what is still fetched, both at once.
 * - A move of the head fetches a side of the buffer that came in only when the page's own ids are among it, or when
 *   what is left fetched on that side is down to half the buffer size or less; then it fetches the whole side, so the
 *   buffer is full again.
 *
 * @param plan The plan before.
 * @param change The page change.
 * @returns The plan after: what is fetched and what to fetch now.
 */
function proofQueuePageFetchPlan(plan: ProofQueuePageFetchPlan, change: ProofQueuePageChange): ProofQueuePageFetchPlan {
    const { pageIds, bufferedIds, controls, isFromControls } = change;
    const bufferSize = controls[3];
    if (plan.fetchedIds === undefined || isDisjoint(plan.fetchedIds, bufferedIds))
        return {
            fetchedIds: { from: bufferedIds.from, to: bufferedIds.to },
            idsToFetch: bufferedIds.from < bufferedIds.to ? [{ from: bufferedIds.from, to: bufferedIds.to }] : [],
        };
    const stillFetchedFrom = plan.fetchedIds.from > bufferedIds.from ? plan.fetchedIds.from : bufferedIds.from;
    const stillFetchedTo = plan.fetchedIds.to < bufferedIds.to ? plan.fetchedIds.to : bufferedIds.to;
    const below = { from: bufferedIds.from, to: stillFetchedFrom };
    const above = { from: stillFetchedTo, to: bufferedIds.to };
    const isBelowDue =
        below.from < below.to &&
        (isFromControls || !isDisjoint(below, pageIds) || (pageIds.from - stillFetchedFrom) * 2n <= bufferSize);
    const isAboveDue =
        above.from < above.to &&
        (isFromControls || !isDisjoint(above, pageIds) || (stillFetchedTo - pageIds.to) * 2n <= bufferSize);
    return {
        fetchedIds: { from: isBelowDue ? below.from : stillFetchedFrom, to: isAboveDue ? above.to : stillFetchedTo },
        idsToFetch: [...(isBelowDue ? [below] : []), ...(isAboveDue ? [above] : [])],
    };
}

/**
 * The rows of one page of a proof queue view, newest first or oldest first, kept up to date as the head moves, with
 * a buffer of fetched rows beyond each edge of the page.
 *
 * - Opening the page fetches the page and its buffer at once, in one fetcher.
 * - Changing the page number, page size, direction or buffer size fetches at once the ids kept that are not fetched
 *   yet. After a jump that shares no ids with what was fetched, such as page 1 to page 10000, that is every id kept.
 * - When the head moves, the page shifts at once: rows already in the buffer show straight away. The head's moves are
 *   pooled for `headMovePoolingMs` from the first one, and a side of the buffer is fetched only when the page's own
 *   ids need it or the side is down to half the buffer size or less; then the whole side is fetched.
 * - Rows that move out of the page and its buffer are dropped, and a fetcher whose ids all did is stopped.
 *
 * Unsubscribing stops every fetcher the page started.
 *
 * @param options The head, the controls, and how rows are fetched.
 * @returns The page's rows in the order they are shown, each time they change.
 */
export function proofQueuePage$<TRow, TIdentity, TQueries extends Record<string, ArcStoreQueryValue>>(
    options: ProofQueuePageOptions<TRow, TIdentity, TQueries>
): Observable<readonly TRow[]> {
    const { head, pageNumber$, pageSize$, direction$, bufferSize$, startFetcher, headMovePoolingMs } = options;

    return defer(() => {
        const proofQueuePageControls$ = combineLatest([pageNumber$, pageSize$, direction$, bufferSize$]);
        // Each change of the page: the page's ids and its buffered ids, worked out from the same head and controls.
        // One change reaches the three streams one after another, so they are gathered before the change is read.
        const proofQueuePageChange$ = combineLatest([
            proofQueueWindow$(head, pageNumber$, pageSize$, direction$),
            proofQueueBufferedWindow$(head, pageNumber$, pageSize$, direction$, bufferSize$),
            proofQueuePageControls$,
        ]).pipe(
            debounceTime(0, asapScheduler),
            scan(
                (changeBefore: ProofQueuePageChange | undefined, [pageIds, bufferedIds, controls]): ProofQueuePageChange => ({
                    pageIds,
                    bufferedIds,
                    controls,
                    isFromControls: changeBefore === undefined || changeBefore.controls !== controls,
                }),
                undefined
            ),
            shareReplay({ bufferSize: 1, refCount: true })
        );

        // The rows each fetcher reads, segment by segment, while any of its ids are still kept. A change from the
        // controls goes to the fetch plan at once and starts a new pooling of the head moves after it; a head move
        // still pooled from before it is dropped, since the change from the controls already covers it.
        const fetchedProofQueuePageRows$ = proofQueuePageChange$.pipe(
            filter(({ isFromControls }) => isFromControls),
            switchMap((controlsChange) =>
                concat(
                    of(controlsChange),
                    proofQueuePageChange$.pipe(
                        filter(({ isFromControls }) => !isFromControls),
                        auditTime(headMovePoolingMs)
                    )
                )
            ),
            scan(proofQueuePageFetchPlan, { fetchedIds: undefined, idsToFetch: [] }),
            mergeMap(({ idsToFetch }) => from(idsToFetch)),
            mergeMap((fetcherRange) =>
                defer(() => {
                    const fetcher = startFetcher(fetcherRange);
                    return fetcher.read$.pipe(
                        pairwise(),
                        map(
                            ([readBefore, readNow]): FetchedProofQueuePageRows<TRow> => ({
                                firstId: fetcherRange.from + BigInt(readBefore.length),
                                rows: readNow.slice(readBefore.length),
                            })
                        ),
                        finalize(() => fetcher.stop())
                    );
                }).pipe(
                    takeUntil(
                        proofQueuePageChange$.pipe(filter(({ bufferedIds }) => isDisjoint(bufferedIds, fetcherRange)))
                    )
                )
            )
        );

        // The kept rows in id order. A page change keeps the slice of rows still kept and adds empty slots at the edges
        // that moved; a fetched segment is spliced in at the slot of its first id. The slots never leave this scan, so
        // a segment is spliced into them in place.
        const proofQueuePageSlots$ = merge(
            proofQueuePageChange$.pipe(
                map(
                    (change) =>
                        (slots: ProofQueuePageSlots<TRow> | undefined): ProofQueuePageSlots<TRow> => {
                            const { bufferedIds } = change;
                            const slotCount = Number(bufferedIds.to - bufferedIds.from);
                            if (slots === undefined)
                                return { change, rows: new Array<TRow | undefined>(slotCount).fill(undefined) };
                            // How far the first kept id moved: up when positive, down when negative.
                            const moved = Number(bufferedIds.from - slots.change.bufferedIds.from);
                            const emptyBefore = Math.min(slotCount, Math.max(0, -moved));
                            const stillKept = slots.rows.slice(Math.max(0, moved), Math.max(0, slotCount + moved));
                            const emptyAfter = Math.max(0, slotCount - emptyBefore - stillKept.length);
                            return {
                                change,
                                rows: [
                                    ...new Array<TRow | undefined>(emptyBefore).fill(undefined),
                                    ...stillKept.slice(0, slotCount - emptyBefore),
                                    ...new Array<TRow | undefined>(emptyAfter).fill(undefined),
                                ],
                            };
                        }
                )
            ),
            fetchedProofQueuePageRows$.pipe(
                map(
                    ({ firstId, rows: fetchedRows }) =>
                        (slots: ProofQueuePageSlots<TRow> | undefined): ProofQueuePageSlots<TRow> | undefined => {
                            if (slots === undefined) return slots;
                            const firstSlot = Number(firstId - slots.change.bufferedIds.from);
                            const firstOnSlots = Math.max(0, -firstSlot);
                            const endOnSlots = Math.min(fetchedRows.length, slots.rows.length - firstSlot);
                            if (firstOnSlots < endOnSlots)
                                slots.rows.splice(
                                    firstSlot + firstOnSlots,
                                    endOnSlots - firstOnSlots,
                                    ...fetchedRows.slice(firstOnSlots, endOnSlots)
                                );
                            return slots;
                        }
                )
            )
        ).pipe(
            scan(
                (slots: ProofQueuePageSlots<TRow> | undefined, change) => change(slots),
                undefined
            )
        );

        // The page's own rows in the order they are shown, in one pass over its slots: id order oldest first, from the
        // last slot back newest first, leaving out the slots not fetched yet.
        return proofQueuePageSlots$.pipe(
            map((slots): readonly TRow[] => {
                if (slots === undefined) return [];
                const { pageIds, bufferedIds, controls } = slots.change;
                const pageRows = slots.rows.slice(
                    Number(pageIds.from - bufferedIds.from),
                    Number(pageIds.to - bufferedIds.from)
                );
                const keepFetched = (shown: TRow[], row: TRow | undefined): TRow[] => {
                    if (row !== undefined) shown.push(row);
                    return shown;
                };
                return controls[2] === 'desc' ? pageRows.reduceRight(keepFetched, []) : pageRows.reduce(keepFetched, []);
            })
        );
    });
}

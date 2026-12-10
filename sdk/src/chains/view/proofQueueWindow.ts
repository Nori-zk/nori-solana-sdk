import { type RunningMachineSet } from '@yaw-rx/ystate';
import { combineLatest, filter, map, type Observable, switchMap } from 'rxjs';
import { BridgeStateGraph } from '../../proofQueue/bridgeState.js';
import { ProofQueueHeadGraph } from '../../proofQueue/proofQueueHead.js';
import { readMachineValues$ } from '../../rpc/connection/operations/readThroughConnections.impl.js';
import { type ProofRequestHistoryOrder } from '../../rpc/eth/proofRequestsByTarget.js';

/**
 * The head a proof queue window is over: the request head on Ethereum (`proofQueueRequestHead$`) or the batch head
 * on Solana (`proofQueueBatchHead$`).
 */
export type ProofQueueHead =
    | {
          proofQueueRequestHead$: Observable<
              RunningMachineSet<typeof ProofQueueHeadGraph.nodes, typeof ProofQueueHeadGraph.edges>
          >;
      }
    | {
          proofQueueBatchHead$: Observable<
              RunningMachineSet<typeof BridgeStateGraph.nodes, typeof BridgeStateGraph.edges>
          >;
      };

/**
 * The positions one page shows, `[from, to)`, and how many pages there are. A page past the end has `from` equal to
 * `to` and shows nothing.
 */
export interface ProofQueueWindow {
    /** The first position the page shows. */
    from: bigint;
    /** One past the last position the page shows. */
    to: bigint;
    /** How many pages of this size there are up to the head. */
    pageCount: bigint;
}

/**
 * The head's value, each time it is read or pushed: the request head's `head`, or the batch head's
 * `proofQueueBatchCount`.
 *
 * @param head The request head or the batch head.
 * @returns The head's value, once it has been read and each time it changes.
 */
export function proofQueueHeadValue$(head: ProofQueueHead): Observable<bigint> {
    if ('proofQueueRequestHead$' in head)
        return head.proofQueueRequestHead$.pipe(
            switchMap((machine) => readMachineValues$(machine)),
            map(({ head: requestHead }) => requestHead),
            filter((requestHead) => requestHead !== undefined)
        );
    return head.proofQueueBatchHead$.pipe(
        switchMap((machine) => readMachineValues$(machine)),
        map(({ bridgeState }) => bridgeState),
        filter((bridgeState) => bridgeState !== undefined),
        map(({ proofQueueBatchCount }) => proofQueueBatchCount)
    );
}

/**
 * The positions a page of a proof queue view shows, worked out again whenever the head, the page number, the page
 * size or the direction changes. The positions run from 0 up to the head: request ids up to the request head on
 * Ethereum, or batch indices up to the batch head on Solana.
 *
 * - Ascending, page 0 is the oldest: the page starts at `pageNumber * pageSize`, and the head moving changes only
 *   where the last page ends.
 * - Descending, page 0 is the newest: the page ends at `head - pageNumber * pageSize`, so every move of the head
 *   moves every page by as much.
 *
 * @param head The request head or the batch head.
 * @param pageNumber$ The page number, from 0.
 * @param pageSize$ How many positions a page shows; at least 1.
 * @param direction$ Ascending (`'asc'`) or descending (`'desc'`).
 * @returns The page's positions and the page count, each time any input changes.
 */
export function proofQueueWindow$(
    head: ProofQueueHead,
    pageNumber$: Observable<bigint>,
    pageSize$: Observable<bigint>,
    direction$: Observable<ProofRequestHistoryOrder>
): Observable<ProofQueueWindow> {
    return combineLatest([proofQueueHeadValue$(head), pageNumber$, pageSize$, direction$]).pipe(
        map(([headValue, pageNumber, pageSize, direction]): ProofQueueWindow => {
            const pageCount = (headValue + pageSize - 1n) / pageSize;
            if (direction === 'asc') {
                const from = pageNumber * pageSize < headValue ? pageNumber * pageSize : headValue;
                const to = from + pageSize < headValue ? from + pageSize : headValue;
                return { from, to, pageCount };
            }
            const to = headValue - pageNumber * pageSize > 0n ? headValue - pageNumber * pageSize : 0n;
            const from = to - pageSize > 0n ? to - pageSize : 0n;
            return { from, to, pageCount };
        })
    );
}

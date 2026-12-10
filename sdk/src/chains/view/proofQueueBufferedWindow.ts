import { combineLatest, map, type Observable } from 'rxjs';
import { type ProofRequestHistoryOrder } from '../../rpc/eth/proofRequestsByTarget.js';
import { type ProofQueueHead, proofQueueHeadValue$, type ProofQueueWindow } from './proofQueueWindow.js';

/**
 * The positions a page of a proof queue view keeps fetched: the page's positions and up to `bufferSize` beyond each
 * edge, stopping at 0 and at the head, worked out again whenever the head, the page number, the page size, the
 * direction or the buffer size changes. The positions run from 0 up to the head: request ids up to the request head
 * on Ethereum, or batch indices up to the batch head on Solana.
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
 * @param bufferSize$ How many positions beyond each edge of the page are kept fetched.
 * @returns The positions kept fetched and the page count, each time any input changes.
 */
export function proofQueueBufferedWindow$(
    head: ProofQueueHead,
    pageNumber$: Observable<bigint>,
    pageSize$: Observable<bigint>,
    direction$: Observable<ProofRequestHistoryOrder>,
    bufferSize$: Observable<bigint>
): Observable<ProofQueueWindow> {
    return combineLatest([proofQueueHeadValue$(head), pageNumber$, pageSize$, direction$, bufferSize$]).pipe(
        map(([headValue, pageNumber, pageSize, direction, bufferSize]): ProofQueueWindow => {
            const pageCount = (headValue + pageSize - 1n) / pageSize;
            if (direction === 'asc') {
                const pageFrom = pageNumber * pageSize < headValue ? pageNumber * pageSize : headValue;
                const pageTo = pageFrom + pageSize < headValue ? pageFrom + pageSize : headValue;
                const from = pageFrom - bufferSize > 0n ? pageFrom - bufferSize : 0n;
                const to = pageTo + bufferSize < headValue ? pageTo + bufferSize : headValue;
                return { from, to, pageCount };
            }
            const pageTo = headValue - pageNumber * pageSize > 0n ? headValue - pageNumber * pageSize : 0n;
            const pageFrom = pageTo - pageSize > 0n ? pageTo - pageSize : 0n;
            const from = pageFrom - bufferSize > 0n ? pageFrom - bufferSize : 0n;
            const to = pageTo + bufferSize < headValue ? pageTo + bufferSize : headValue;
            return { from, to, pageCount };
        })
    );
}

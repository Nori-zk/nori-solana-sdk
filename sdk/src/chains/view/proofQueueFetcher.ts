import { define, type StateUnion } from '@yaw-rx/ystate';

/**
 * This graph says how far a proof queue fetcher has got through the range it was made for. A fetcher reads one
 * range of request ids, batch numbers or blocks with one RPC method (Ethereum calls, Ethereum logs or Solana
 * accounts), in segments as large as that method's config allows, one segment after another.
 *
 * - It starts in `nothingRead`.
 * - It reads each segment in `readingSegment`. A segment is read by a read-through machine, which waits for the
 *   connections and retries until the read is satisfied, so the fetcher has no failed node.
 * - Between segments it is in `moreToRead`, at the position the next segment starts from.
 * - Once the last segment has landed it is in `allRead`, and it is finished.
 *
 * What it reads is not held in this graph: it goes into the store and into the fetcher's list.
 */
export const ProofQueueFetcherGraph = define({
    nodes: {
        // Nothing has been read yet.
        nothingRead: {},
        // The segment from `from` up to `to` (not included) is being read.
        readingSegment: { from: 0n, to: 0n },
        // A segment has landed and the range goes on; the next segment starts at `from`.
        moreToRead: { from: 0n },
        // The whole range has been read.
        allRead: {},
    },
    edges: {
        firstSegmentStarted: { from: 'nothingRead', to: 'readingSegment', on: 'segmentStarted.next' },
        rangeEmpty: { from: 'nothingRead', to: 'allRead', on: 'rangeEmpty.next' },
        nextSegmentStarted: { from: 'moreToRead', to: 'readingSegment', on: 'segmentStarted.next' },
        segmentLanded: { from: 'readingSegment', to: 'moreToRead', on: 'segmentLanded.next' },
        lastSegmentLanded: { from: 'readingSegment', to: 'allRead', on: 'lastSegmentLanded.next' },
    },
});

/** The fetcher's state: a node of the graph and its data. */
export type ProofQueueFetcherState = StateUnion<typeof ProofQueueFetcherGraph.nodes>;

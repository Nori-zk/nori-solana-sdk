import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../rpc/connection/operations/readThroughConnections2.js';

const noSamples: ChainClockFittedSample[] = [];
const noSetAside: ChainClockFittedSample | undefined = undefined;
const noMeanAt: number | undefined = undefined;
const noMeanPosition: number | undefined = undefined;
const noPositionsPerMs: number | undefined = undefined;
const noSpreadOfSampleTimes: number | undefined = undefined;
const noTotalWeight: number | undefined = undefined;
const noResidualScale: number | undefined = undefined;
const noWaitingOn: string[] = [];
const noPosition: number | undefined = undefined;

/**
 * One sample of a chain's position that the clock fits its estimate to: the
 * chain's slot or block, and the moments on our clock the request went out
 * and its answer came back. The chain's node held that position at some
 * moment between the two.
 */
export type ChainClockFittedSample = { position: number; sentAt: number; receivedAt: number };

/**
 * The estimate every live node of the clock carries: a straight line through
 * the samples, fitted by weighted least squares, that says which slot or
 * block the chain is at for any moment on our clock, and how far that may be
 * off.
 *
 * Each sample counts by how exactly it says where the chain was: a whole
 * position read off a continuous one, at a moment somewhere within its round
 * trip, so a slow or queued answer counts for less. The line is
 * `meanPosition + positionsPerMs * (now - meanAt)`. How far it may be off at
 * `now`, in slots or blocks, is the square root of
 * `residualScale * (1 / totalWeight + (now - meanAt)^2 / spreadOfSampleTimes)`
 * plus, for each ms past the newest sample, what the chain has shown it adds:
 * `unexplainedSquaredError / msPredictedAhead`. Every sample that agrees with
 * the line adds to it, so the line's own uncertainty shrinks and the samples
 * come further apart, until what the chain adds past the newest sample is
 * what decides when the next one is due.
 */
const estimate = {
    /** The samples the line is fitted to, oldest first: every one since the line last restarted. */
    samples: noSamples,
    /** A sample the line could not explain, set aside; a second one in a row restarts the line from the two. */
    setAside: noSetAside,
    /** The weighted mean of the samples' moments on our clock: each one midway through its round trip. */
    meanAt: noMeanAt,
    /** The weighted mean of the samples' positions. */
    meanPosition: noMeanPosition,
    /** The chain's slots or blocks per ms of our clock: the line's slope. */
    positionsPerMs: noPositionsPerMs,
    /** The weighted spread of the samples' moments: the weighted sum of their squared distances from `meanAt`. */
    spreadOfSampleTimes: noSpreadOfSampleTimes,
    /** The sum of the samples' weights: one over the variance, in slots or blocks squared, of where each says the chain was. */
    totalWeight: noTotalWeight,
    /**
     * How far the samples fall from the line against what their own round
     * trips and whole-number readings explain: 1 when those explain it, more
     * when the chain's node answers further off, such as finality moving on
     * in lumps.
     */
    residualScale: noResidualScale,
    /**
     * The sum, over every sample that landed while there was a line, of how
     * far it landed from where the line said it would be, squared, beyond
     * what the line's own uncertainty and the sample's reading explained, in
     * slots or blocks squared. It is what the chain did that a straight line
     * could not foresee: missed slots, slot times drifting, finality moving
     * on in lumps. It is kept when the line restarts, as it is about the
     * chain, not the line.
     */
    unexplainedSquaredError: 0,
    /**
     * The sum, over the same samples, of how far past the newest sample
     * before it each one's prediction reached, in ms.
     */
    msPredictedAhead: 0,
    /** Every sample that landed, set aside or not. */
    samplesTaken: 0,
    /** Samples that failed since the last one that landed; the sample retries by itself. */
    failedSamples: 0,
    /** What the last failed sample said. */
    error: '',
};

/**
 * A chain's clock: which slot or block the chain is at, on our clock, kept
 * by sampling the chain rather than by being pushed every slot or block. It
 * synchronises the chain's time with ours, so a subscription's lag (the
 * chain's current slot or block past the one its newest push is about) can
 * be measured. It learns the chain's tick (400 ms on Solana, 12 s on
 * Ethereum, whatever a local node is set to) from its own samples, and how
 * fast its knowledge of the chain goes stale from how far each sample lands
 * from its prediction, so nothing about the chain's timing is configured.
 *
 * Each sample is a machine of its own (`ChainClockSampleGraph`), read
 * through the chain's connections. The time to the next sample is worked out
 * after each one. Until the line says where the chain is within one slot or
 * block, each wait is as long as the time since the first sample, so the
 * waits double until the samples show the chain moving. After that, the next
 * sample goes when the estimate's uncertainty would grow past one slot or
 * block, less the newest sample's round trip, so it lands in time: the line's
 * own uncertainty shrinks as samples agree with it, and what the chain has
 * shown it adds past the newest sample keeps the samples from coming further
 * apart than the chain allows.
 *
 * - `unsynced`: the line does not yet say where the chain is within one slot
 *   or block, or there is no line: the samples have not shown the chain
 *   moving.
 * - `tracking`: the line says where the chain is within one slot or block.
 *   Each sample that agrees with it adds to it (`sampledWhileTracking`). A
 *   sample it cannot explain (further from it than the furthest of its
 *   samples, the estimate's uncertainty and the sample's round trip allow)
 *   is set aside; a second in a row restarts the line from the two
 *   (`estimateRestartedWhileTracking`).
 * - `stale`: the line is kept, but no sample confirmed it before its
 *   uncertainty grew past one slot or block, or the connection was lost
 *   since. It still answers, and says how far off it may be; a sample brings
 *   it back (`recovered`).
 * - `waitingForConnection`: the sample waits for the chain's connection,
 *   named in `waitingOn`. The line is kept; once the connection is back the
 *   clock is `stale` until the sample lands, or `unsynced` when it had no
 *   rate.
 * - A failed sample is recorded in `failedSamples` and `error`; it retries
 *   by itself and leaves the clock in its node.
 */
export const ChainClockGraph = define({
    nodes: {
        unsynced: { ...estimate },
        tracking: { ...estimate },
        stale: { ...estimate },
        waitingForConnection: { ...estimate, waitingOn: noWaitingOn },
    },
    edges: {
        sampledWhileUnsynced: { from: 'unsynced', to: 'unsynced', on: 'sampleLeftRateUnknown.next' },
        synced: { from: 'unsynced', to: 'tracking', on: 'sampleGaveRate.next' },
        sampleSetAsideWhileUnsynced: { from: 'unsynced', to: 'unsynced', on: 'sampleSetAside.next' },
        sampleFailedWhileUnsynced: { from: 'unsynced', to: 'unsynced', on: 'sampleFailed.next' },
        connectionLostWhileUnsynced: { from: 'unsynced', to: 'waitingForConnection', on: 'connectionLost.next' },

        sampledWhileTracking: { from: 'tracking', to: 'tracking', on: 'sampleGaveRate.next' },
        estimateRestartedWhileTracking: { from: 'tracking', to: 'unsynced', on: 'sampleLeftRateUnknown.next' },
        sampleSetAsideWhileTracking: { from: 'tracking', to: 'tracking', on: 'sampleSetAside.next' },
        sampleFailedWhileTracking: { from: 'tracking', to: 'tracking', on: 'sampleFailed.next' },
        bandExpired: { from: 'tracking', to: 'stale', on: 'bandPastTolerance.next' },
        connectionLostWhileTracking: { from: 'tracking', to: 'waitingForConnection', on: 'connectionLost.next' },

        recovered: { from: 'stale', to: 'tracking', on: 'sampleGaveRate.next' },
        estimateRestartedWhileStale: { from: 'stale', to: 'unsynced', on: 'sampleLeftRateUnknown.next' },
        sampleSetAsideWhileStale: { from: 'stale', to: 'stale', on: 'sampleSetAside.next' },
        sampleFailedWhileStale: { from: 'stale', to: 'stale', on: 'sampleFailed.next' },
        connectionLostWhileStale: { from: 'stale', to: 'waitingForConnection', on: 'connectionLost.next' },

        connectionsChangedWhileWaiting: {
            from: 'waitingForConnection',
            to: 'waitingForConnection',
            on: 'connectionsChanged.next',
        },
        connectionRestoredWithRateKnown: {
            from: 'waitingForConnection',
            to: 'stale',
            on: 'connectionRestoredWithRateKnown.next',
        },
        connectionRestoredWithRateUnknown: {
            from: 'waitingForConnection',
            to: 'unsynced',
            on: 'connectionRestoredWithRateUnknown.next',
        },
    },
});

/** The clock's state: a node of the graph and its data. */
export type ChainClockState = StateUnion<typeof ChainClockGraph.nodes>;

/**
 * One sample of a chain's clock, read through the chain's connections
 * (`readThroughConnectionsOf`) once: the slot or block the chain's node
 * answered with, and the moments on our clock the request went out and the
 * answer came back. `position` is `undefined` until read.
 */
export const ChainClockSampleGraph = define(
    readThroughConnectionsOf({
        position: noPosition,
        sentAt: 0,
        receivedAt: 0,
    })
);

/** A clock sample's state: a node of the graph and its data. */
export type ChainClockSampleState = StateUnion<typeof ChainClockSampleGraph.nodes>;

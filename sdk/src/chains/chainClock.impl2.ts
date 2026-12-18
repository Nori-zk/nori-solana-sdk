import { type RunningMachineSet } from '@yaw-rx/ystate';
import {
    defer,
    distinctUntilChanged,
    EMPTY,
    filter,
    finalize,
    map,
    NEVER,
    type Observable,
    of,
    repeat,
    ReplaySubject,
    switchMap,
    take,
    takeWhile,
    timer,
    withLatestFrom,
} from 'rxjs';
import { type ApiMethodTransportSupport, type RequestTransport } from '../rpc/connection/apiMethodTransportSupport2.js';
import { type ConnectorWithReads } from '../rpc/connection/connections2.js';
import {
    dueOn,
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl2.js';
import { currentNode$ } from '../utils/machines.js';
import {
    type ChainClockFittedSample,
    ChainClockGraph,
    ChainClockSampleGraph,
    type ChainClockSampleState,
    type ChainClockState,
} from './chainClock2.js';
import { isNode, nodeDataOnEntry$ } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions, untilStopped } from '@yaw-rx/ystate/operators';

/** The estimate a live node of the clock carries. */
export type ChainClockEstimate = Extract<ChainClockState, { node: 'unsynced' }>['data'];

/**
 * One sample of the chain's clock as it landed: the slot or block the
 * chain's node answered with, and the moments on our clock the request went
 * out and the answer came back. The chain's node read its position somewhere
 * between the two.
 */
export interface ChainClockSample {
    position: number;
    sentAt: number;
    receivedAt: number;
}

/**
 * How far off, in slots or blocks, the clock must say where the chain is
 * while it is `tracking`: lag is counted in whole slots or blocks, so the
 * clock must place the chain within one.
 */
const ONE_POSITION = 1;

/**
 * The variance, in slots or blocks squared, of a whole position read off a
 * continuous one: anywhere within one position, all equally likely.
 */
const WHOLE_POSITION_VARIANCE = 1 / 12;

/**
 * How far a whole position read off a continuous one may fall from a line
 * fitted through such readings, in slots or blocks: half a position.
 */
const HALF_POSITION = 1 / 2;

/**
 * How many bands off the line a sample may land and still be one the line
 * explains: three standard deviations, which a sample the line does explain
 * passes 997 times in 1000. The band is one standard deviation, and each
 * sample is timed for when the band reaches one position, so at one band a
 * regular chain's samples would be set aside about one time in seven.
 */
const BANDS_A_SAMPLE_MAY_LAND_OFF = 3;

/** The moment on our clock a sample is taken at: midway through its round trip. */
const midpointOf = ({ sentAt, receivedAt }: ChainClockFittedSample): number => (sentAt + receivedAt) / 2;

/** The estimate's line: the fields fitted to its samples. */
interface ChainClockLine {
    meanAt: number | undefined;
    meanPosition: number | undefined;
    positionsPerMs: number | undefined;
    spreadOfSampleTimes: number | undefined;
    totalWeight: number | undefined;
    residualScale: number | undefined;
}

/** No line: the samples have not shown the chain moving. */
const NO_LINE: ChainClockLine = {
    meanAt: undefined,
    meanPosition: undefined,
    positionsPerMs: undefined,
    spreadOfSampleTimes: undefined,
    totalWeight: undefined,
    residualScale: undefined,
};

/**
 * The weighted least-squares line through the samples: the chain's
 * position against our clock. Each sample weighs one over the variance of
 * where it says the chain was: its whole-number reading, and the moment
 * within its round trip, which at `positionsPerMs` is that many positions
 * wide. Without a rate yet, each counts its reading alone. An older sample
 * also says less about where the chain is now, by what the chain has shown
 * it adds for each ms (`addedPerMs`) since it was taken, so old samples fade
 * at the rate the chain drifts. There is no line while the samples say the
 * chain stood still or went back.
 *
 * @param samples The samples, oldest first.
 * @param positionsPerMs The rate the samples' round trips are weighted at, if known.
 * @param addedPerMs What the chain has shown it adds, in slots or blocks squared, for each ms.
 * @returns The line's fields of the estimate, all `undefined` while there is no line.
 */
function weightedLineThrough(
    samples: ChainClockFittedSample[],
    positionsPerMs: number | undefined,
    addedPerMs: number
): ChainClockLine {
    if (samples.length < 2) return NO_LINE;
    const newestAt = midpointOf(samples[samples.length - 1]);
    const points = samples.map((sample) => {
        const roundTripPositions = positionsPerMs === undefined ? 0 : positionsPerMs * (sample.receivedAt - sample.sentAt);
        return {
            at: midpointOf(sample),
            position: sample.position,
            weight:
                1 /
                (WHOLE_POSITION_VARIANCE + roundTripPositions ** 2 / 12 + addedPerMs * (newestAt - midpointOf(sample))),
        };
    });
    const totalWeight = points.reduce((sum, { weight }) => sum + weight, 0);
    const meanAt = points.reduce((sum, { at, weight }) => sum + weight * at, 0) / totalWeight;
    const meanPosition = points.reduce((sum, { position, weight }) => sum + weight * position, 0) / totalWeight;
    const spreadOfSampleTimes = points.reduce((sum, { at, weight }) => sum + weight * (at - meanAt) ** 2, 0);
    const covariance = points.reduce(
        (sum, { at, position, weight }) => sum + weight * (at - meanAt) * (position - meanPosition),
        0
    );
    const rate = covariance / spreadOfSampleTimes;
    if (!(rate > 0)) return NO_LINE;
    const weightedSquaredResiduals = points.reduce(
        (sum, { at, position, weight }) => sum + weight * (position - (meanPosition + rate * (at - meanAt))) ** 2,
        0
    );
    // Two samples lie on their line exactly, which says nothing of how far the chain's node strays from it.
    const residualScale = samples.length > 2 ? Math.max(1, weightedSquaredResiduals / (samples.length - 2)) : 1;
    return { meanAt, meanPosition, positionsPerMs: rate, spreadOfSampleTimes, totalWeight, residualScale };
}

/**
 * The estimate with its samples replaced and its line fitted to them: once
 * to find the rate, then again with each sample weighted by its round trip
 * at that rate, each older sample fading by what the chain has shown it
 * adds for each ms since.
 *
 * @param estimate The estimate.
 * @param samples The samples to fit, oldest first.
 * @returns The estimate fitted to `samples`.
 */
function fittedTo(estimate: ChainClockEstimate, samples: ChainClockFittedSample[]): ChainClockEstimate {
    const addedPerMs = squaredErrorAddedPerMs(estimate);
    const first = weightedLineThrough(samples, undefined, addedPerMs);
    return {
        ...estimate,
        samples,
        ...(first.positionsPerMs === undefined ? first : weightedLineThrough(samples, first.positionsPerMs, addedPerMs)),
    };
}

/**
 * The position the estimate says the chain is at, at `now`, as a real
 * number: the whole slot or block it is in is its floor.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The position, or `undefined` while there is no line.
 */
export function positionAt(estimate: ChainClockEstimate, now: number): number | undefined {
    const { meanAt, meanPosition, positionsPerMs } = estimate;
    if (meanAt === undefined || meanPosition === undefined || positionsPerMs === undefined) return undefined;
    return meanPosition + positionsPerMs * (now - meanAt);
}

/**
 * What the chain has shown it adds, in slots or blocks squared, to how far
 * off the estimate may be for each ms past its newest sample: what the
 * samples' landings could not explain, over how far ahead their predictions
 * reached.
 *
 * @param estimate The estimate.
 * @returns The squared error added per ms; 0 before any sample landed while there was a line.
 */
const squaredErrorAddedPerMs = ({ unexplainedSquaredError, msPredictedAhead }: ChainClockEstimate): number =>
    msPredictedAhead > 0 ? Math.max(0, unexplainedSquaredError) / msPredictedAhead : 0;

/**
 * How far the line's samples scatter around it, as a prediction from the
 * line must count it. The scatter (`residualScale`) is measured on the same
 * samples the line is fitted to, so with `n - 2` samples left over a
 * prediction's error has `(n - 2) / (n - 4)` times the variance the scatter
 * says, and no bound while `n - 2` is 2 or less: a line through four samples
 * or fewer does not yet say where the chain is.
 *
 * @param estimate The estimate.
 * @param residualScale The line's scatter.
 * @returns The scatter a prediction counts; `Infinity` with four samples or fewer.
 */
const scatterOfAPrediction = (estimate: ChainClockEstimate, residualScale: number): number => {
    const leftOver = estimate.samples.length - 2;
    return leftOver <= 2 ? Infinity : (residualScale * leftOver) / (leftOver - 2);
};

/**
 * How far off, in slots or blocks squared, the line itself may be at `now`:
 * its uncertainty from its samples, which grows with the distance from the
 * samples' weighted mean moment.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The squared error, or `undefined` while there is no line.
 */
function lineSquaredErrorAt(estimate: ChainClockEstimate, now: number): number | undefined {
    const { meanAt, spreadOfSampleTimes, totalWeight, residualScale } = estimate;
    if (
        meanAt === undefined ||
        spreadOfSampleTimes === undefined ||
        totalWeight === undefined ||
        residualScale === undefined
    )
        return undefined;
    return scatterOfAPrediction(estimate, residualScale) * (1 / totalWeight + (now - meanAt) ** 2 / spreadOfSampleTimes);
}

/**
 * How far off, in slots or blocks, the estimate's position may be at `now`:
 * the line's own uncertainty there, plus what the chain has shown it adds
 * for each ms past the newest sample.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The band, or `undefined` while there is no line.
 */
export function bandAt(estimate: ChainClockEstimate, now: number): number | undefined {
    const lineSquaredError = lineSquaredErrorAt(estimate, now);
    if (lineSquaredError === undefined) return undefined;
    const newest = estimate.samples.at(-1);
    const msPastNewest = newest === undefined ? 0 : Math.max(0, now - midpointOf(newest));
    return Math.sqrt(lineSquaredError + squaredErrorAddedPerMs(estimate) * msPastNewest);
}

/**
 * How long from `now` until the estimate's band grows to `band`.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @param band The band, in slots or blocks.
 * @returns The ms left: 0 once it is there, `Infinity` while there is no line.
 */
function msUntilBand(estimate: ChainClockEstimate, now: number, band: number): number {
    const { meanAt, spreadOfSampleTimes, totalWeight, residualScale } = estimate;
    const newest = estimate.samples.at(-1);
    if (
        meanAt === undefined ||
        spreadOfSampleTimes === undefined ||
        totalWeight === undefined ||
        residualScale === undefined ||
        newest === undefined
    )
        return Infinity;
    // band^2 = scatter * (1 / totalWeight + d^2 / spread) + added * (d + meanAt - newestAt), solved for d, the
    // distance from the mean moment, past the newest sample.
    const scatter = scatterOfAPrediction(estimate, residualScale);
    if (!Number.isFinite(scatter)) return 0;
    const added = squaredErrorAddedPerMs(estimate);
    const squaredTerm = scatter / spreadOfSampleTimes;
    const constantTerm = scatter / totalWeight + added * (meanAt - midpointOf(newest)) - band ** 2;
    const discriminant = added ** 2 - 4 * squaredTerm * constantTerm;
    if (discriminant < 0) return 0;
    const denominator = added + Math.sqrt(discriminant);
    const distance = denominator === 0 ? 0 : (-2 * constantTerm) / denominator;
    return Math.max(0, meanAt + distance - now);
}

/**
 * Whether the estimate says where the chain is within one slot or block at
 * `now`: what `tracking` means.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns `true` within one position.
 */
const withinOnePosition = (estimate: ChainClockEstimate, now: number): boolean =>
    (bandAt(estimate, now) ?? Infinity) <= ONE_POSITION;

/**
 * Whether the estimate a sample left says where the chain is within one slot
 * or block at the moment that sample's answer came back: its newest sample.
 *
 * @param estimate The estimate a landed sample left.
 * @returns `true` within one position.
 */
const withinOnePositionAtNewest = (estimate: ChainClockEstimate): boolean => {
    const newest = estimate.samples.at(-1);
    return newest !== undefined && withinOnePosition(estimate, newest.receivedAt);
};

/**
 * The newest slot or block the chain's node is known to have at `now`, for a
 * read that must not ask past it: while the estimate says where the chain is
 * within one slot or block, its position less how far off it may be, rounded
 * down; before then, the newest sample's position, which the node answered
 * with.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The slot or block, or `undefined` before the first sample lands.
 */
export function positionReachedAt(estimate: ChainClockEstimate, now: number): number | undefined {
    const newest = estimate.samples.at(-1);
    if (newest === undefined) return undefined;
    const position = positionAt(estimate, now);
    const band = bandAt(estimate, now);
    if (position === undefined || band === undefined || !withinOnePosition(estimate, now)) return newest.position;
    return Math.max(newest.position, Math.floor(position - band));
}

/**
 * The newest slot or block the chain's node is known to have, on its clock,
 * now (`positionReachedAt`): once the clock has a sample.
 *
 * @param clock The chain's clock.
 * @returns The slot or block, once.
 */
export function positionReached$(clock: ChainClock): Observable<number> {
    return clock.state$.pipe(
        map((state) => positionReachedAt(estimateOf(state.data), Date.now())),
        filter((position) => position !== undefined),
        take(1)
    );
}

/**
 * How long from `now` until the estimate stops saying where the chain is
 * within one slot or block: what takes `tracking` to `stale`.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The ms left: 0 once past, `Infinity` while there is no line.
 */
export const msUntilBandPastTolerance = (estimate: ChainClockEstimate, now: number): number =>
    msUntilBand(estimate, now, ONE_POSITION);

/**
 * How long from `now` until the next sample is due, the first at once.
 *
 * - After a set-aside sample, at once, to settle whether the line still
 *   holds.
 * - Until the estimate says where the chain is within one slot or block,
 *   as long as the time since the first sample, so the waits double until
 *   the samples show the chain moving, whatever its tick.
 * - After that, when the band would grow past one slot or block, less the
 *   newest sample's round trip so the sample lands in time. The band grows
 *   with the line's own uncertainty and with what the chain has shown it
 *   adds past the newest sample, so the samples come no further apart than
 *   the chain allows.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The ms to wait.
 */
export function msUntilNextSample(estimate: ChainClockEstimate, now: number): number {
    if (estimate.setAside !== undefined) return 0;
    const first = estimate.samples.at(0);
    const newest = estimate.samples.at(-1);
    if (first === undefined || newest === undefined) return 0;
    if (!withinOnePosition(estimate, now)) return Math.max(0, now - midpointOf(first));
    return Math.max(0, msUntilBand(estimate, now, ONE_POSITION) - (newest.receivedAt - newest.sentAt));
}

/**
 * The estimate a landed sample leaves. A sample set aside leaves it with
 * `setAside`; any other is its newest sample, and the estimate gives the rate
 * once it says where the chain is within one slot or block at the moment
 * that sample came back.
 *
 * - While there is a line, the sample is first measured against it: how far
 *   it landed from where the line said, squared, beyond the line's own
 *   uncertainty and the sample's reading, is added to
 *   `unexplainedSquaredError`, and how far past the line's newest sample the
 *   prediction reached is added to `msPredictedAhead`. A sample set aside
 *   for the first time is not measured, as it may be the chain's node
 *   answering wrongly.
 * - While the estimate says where the chain is within one position, a
 *   sample the line cannot explain is set aside once. It cannot be
 *   explained when it is further from the line than the furthest of the
 *   line's own samples (at least the half position a whole-number reading
 *   may fall from it), plus the estimate's uncertainty there, plus half the
 *   sample's round trip in positions. A second in a row means the chain or
 *   our clock really moved: the line restarts from the two.
 * - Otherwise the sample is added and the line fitted again, so it grows
 *   more certain with every sample that agrees.
 * - Before then, a sample behind the newest restarts from it: the chain
 *   never goes back, the node answering does.
 *
 * @param estimate The estimate it lands on.
 * @param sample The sample.
 * @returns The estimate after it.
 */
export function estimateAfterSample(estimate: ChainClockEstimate, sample: ChainClockSample): ChainClockEstimate {
    const taken: ChainClockEstimate = {
        ...estimate,
        samplesTaken: estimate.samplesTaken + 1,
        failedSamples: 0,
        error: '',
    };
    const fitted: ChainClockFittedSample = { position: sample.position, sentAt: sample.sentAt, receivedAt: sample.receivedAt };

    const at = midpointOf(fitted);
    const predicted = positionAt(estimate, at);
    const band = bandAt(estimate, at);
    const lineSquaredError = lineSquaredErrorAt(estimate, at);
    const newest = estimate.samples.at(-1);
    const { positionsPerMs, residualScale } = estimate;
    const roundTripPositions = positionsPerMs === undefined ? 0 : positionsPerMs * (sample.receivedAt - sample.sentAt);
    const measured: ChainClockEstimate =
        predicted !== undefined &&
        lineSquaredError !== undefined &&
        Number.isFinite(lineSquaredError) &&
        residualScale !== undefined &&
        newest !== undefined &&
        at > midpointOf(newest)
            ? {
                  ...taken,
                  unexplainedSquaredError:
                      estimate.unexplainedSquaredError +
                      (sample.position - predicted) ** 2 -
                      lineSquaredError -
                      residualScale * (WHOLE_POSITION_VARIANCE + roundTripPositions ** 2 / 12),
                  msPredictedAhead: estimate.msPredictedAhead + (at - midpointOf(newest)),
              }
            : taken;

    if (predicted !== undefined && band !== undefined && positionsPerMs !== undefined && band <= ONE_POSITION) {
        const furthest = estimate.samples.reduce(
            (most, line) => Math.max(most, Math.abs(line.position - (positionAt(estimate, midpointOf(line)) ?? line.position))),
            HALF_POSITION
        );
        const allowed = furthest + BANDS_A_SAMPLE_MAY_LAND_OFF * band + roundTripPositions / 2;
        if (Math.abs(sample.position - predicted) > allowed) {
            if (estimate.setAside === undefined) return { ...taken, setAside: fitted };
            return fittedTo({ ...measured, setAside: undefined }, [estimate.setAside, fitted]);
        }
        return fittedTo({ ...measured, setAside: undefined }, [...estimate.samples, fitted]);
    }

    const samples = newest !== undefined && fitted.position < newest.position ? [fitted] : [...estimate.samples, fitted];
    return fittedTo({ ...measured, setAside: undefined }, samples);
}

/**
 * The estimate's fields of a state's data, without what only
 * `waitingForConnection` carries.
 *
 * @param data A state's data.
 * @returns The estimate.
 */
function estimateOf(data: ChainClockState['data']): ChainClockEstimate {
    if (!('waitingOn' in data)) return data;
    const { waitingOn: _waitingOn, ...estimate } = data;
    return estimate;
}

/**
 * How a chain's clock samples the chain: through one connector's reads of one kind.
 *
 * @template TRequestKind The kinds of request the connector's reads have.
 * @template TClients The client a read of each kind is given.
 * @template TTransport The transports the connector was configured with.
 * @template TKind The kind of request the samples are.
 */
export interface ChainClockOptions<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
> {
    /** The connector the samples are read through. */
    connector: ConnectorWithReads<TRequestKind, TClients, TTransport>;
    /** The connector's name in the connections: what a sample waits on while the connector cannot serve it. */
    name: string;
    /** The kind of request the samples are. */
    kind: TKind;
    /** Which transports the samples may go through, and which first. */
    support: ApiMethodTransportSupport<TRequestKind, TTransport>;
    /** The read of the chain's position, given the kind's client: its slot or block, once. */
    readPosition: (client: TClients[TKind]) => Observable<number>;
    /** How long a failed sample waits before reading again. */
    backoff?: ReadRetryBackoff;
}

/** A running chain clock, with `stop()`. */
export type ChainClock = RunningMachineSet<typeof ChainClockGraph.nodes, typeof ChainClockGraph.edges>;

/**
 * Starts a chain's clock: samples the chain's position, each sample a
 * read-through machine made when it is due and stopped when it lands, and
 * fits the estimate to them (`ChainClockGraph`).
 *
 * @param options What the samples read, through which connector and transports.
 * @returns The running machine; its nodes carry the estimate. Its control:
 *   - `stop()`: stops the machine; the sample in flight stops with it.
 */
export function startChainClockMachine<
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
>(options: ChainClockOptions<TRequestKind, TClients, TTransport, TKind>): ChainClock {
    const { connector, name, kind, support, readPosition, backoff } = options;
    const started$ = new ReplaySubject<ChainClock>(1);
    const state$ = currentNode$(started$);

    // One sample per sample landed: due when the estimate it landed on says, and kept, with its own waits and
    // retries, while the clock moves on its waits and failures. Each node the sample machine is at, until it lands.
    const sampleEvent$: Observable<ChainClockSampleState> = state$.pipe(
        distinctUntilChanged((previous, next) => previous.data.samplesTaken === next.data.samplesTaken),
        switchMap((state) =>
            timer(msUntilNextSample(estimateOf(state.data), Date.now())).pipe(
                switchMap(() =>
                    defer(() => {
                        const sample = startReadThroughConnectionsMachine(ChainClockSampleGraph, {
                            connector,
                            name,
                            kind,
                            support,
                            read: (client) =>
                                defer(() => {
                                    const sentAt = Date.now();
                                    return readPosition(client).pipe(
                                        map((position) => ({ position, sentAt, receivedAt: Date.now() }))
                                    );
                                }),
                            // A sample is read once.
                            refreshOn: () => dueOn(NEVER),
                            backoff,
                        });
                        return sample.state$.pipe(
                            takeWhile((sampleState) => sampleState.node !== 'current', true),
                            finalize(() => sample.stop())
                        );
                    })
                )
            )
        ),
        heldAcrossTransitions()
    );

    // The estimate the landed sample leaves, worked out on the estimate it landed on. A sample holding no position
    // has not landed.
    const landed$ = sampleEvent$.pipe(
        filter(isNode('current')),
        withLatestFrom(state$),
        map(([{ data: { position, sentAt, receivedAt } }, state]) =>
            position === undefined ? undefined : estimateAfterSample(estimateOf(state.data), { position, sentAt, receivedAt })
        ),
        filter((estimate) => estimate !== undefined)
    );
    // The connection back, with the clock waiting for it, and whether the estimate it kept has a rate.
    const restored$ = sampleEvent$.pipe(
        filter(isNode('loading')),
        withLatestFrom(state$),
        map(([, clock]) => clock),
        filter(isNode('waitingForConnection')),
        map(({ data }) => estimateOf(data))
    );
    // The band reaching the tolerance, timed from each entry into `tracking`.
    const bandPastTolerance$ = nodeDataOnEntry$(state$, 'tracking').pipe(
        switchMap((data) => {
            const ms = msUntilBandPastTolerance(estimateOf(data), Date.now());
            return Number.isFinite(ms) ? timer(ms) : NEVER;
        }),
        take(1)
    );

    const machine = ChainClockGraph.implement({
        sampleGaveRate: {
            $: () => landed$.pipe(filter((estimate) => estimate.setAside === undefined && withinOnePositionAtNewest(estimate))),
            next: (estimate) => estimate,
        },
        sampleLeftRateUnknown: {
            $: () => landed$.pipe(filter((estimate) => estimate.setAside === undefined && !withinOnePositionAtNewest(estimate))),
            next: (estimate) => estimate,
        },
        sampleSetAside: {
            $: () => landed$.pipe(filter((estimate) => estimate.setAside !== undefined)),
            next: (estimate) => estimate,
        },
        sampleFailed: {
            $: () => sampleEvent$.pipe(filter(isNode('failedWhileLoading')), withLatestFrom(state$)),
            next: ([{ data: { error } }, state]) => {
                const estimate = estimateOf(state.data);
                return { ...estimate, failedSamples: estimate.failedSamples + 1, error };
            },
        },
        bandPastTolerance: {
            $: () => bandPastTolerance$.pipe(withLatestFrom(state$)),
            next: ([, state]) => estimateOf(state.data),
        },
        connectionLost: {
            $: () => sampleEvent$.pipe(filter(isNode('waitingForConnectionWhileLoading')), withLatestFrom(state$)),
            next: ([{ data: { waitingOn } }, state]) => ({ ...estimateOf(state.data), waitingOn }),
        },
        connectionsChanged: {
            $: () => sampleEvent$.pipe(filter(isNode('waitingForConnectionWhileLoading')), withLatestFrom(state$)),
            next: ([{ data: { waitingOn } }, state]) => ({ ...estimateOf(state.data), waitingOn }),
        },
        connectionRestoredWithRateKnown: {
            $: () => restored$.pipe(filter((estimate) => estimate.positionsPerMs !== undefined)),
            next: (estimate) => estimate,
        },
        connectionRestoredWithRateUnknown: {
            $: () => restored$.pipe(filter((estimate) => estimate.positionsPerMs === undefined)),
            next: (estimate) => estimate,
        },
    });

    const running = machine.close().start('unsynced');
    started$.next(running);

    return running;
}

/** What a chain's clock says about where the chain is, at one moment. */
export interface ChainPositionEstimate {
    /** The slot or block the chain is in. */
    position: number;
    /** How far off that may be, in slots or blocks. */
    bandPositions: number;
    /** Whether the clock is `tracking`: within tolerance. */
    trusted: boolean;
}

/**
 * Where the chain is, as its clock estimates it: once each time the chain
 * moves to its next slot or block on our clock, worked out from the estimate
 * with no request. Nothing while the clock has no rate; while `stale` or
 * waiting for a connection it still answers, untrusted. It ends when the
 * clock stops.
 *
 * @param clock The chain's clock.
 * @returns The estimate, at each slot or block.
 */
export function chainPositionEstimateOf$(clock: ChainClock): Observable<ChainPositionEstimate> {
    return clock.state$.pipe(
        switchMap((state) => {
            const estimate = estimateOf(state.data);
            const { positionsPerMs } = estimate;
            if (positionsPerMs === undefined) return EMPTY;
            const trusted = state.node === 'tracking';
            return defer(() => {
                const now = Date.now();
                return of({
                    position: Math.floor(positionAt(estimate, now) ?? 0),
                    bandPositions: bandAt(estimate, now) ?? Infinity,
                    trusted,
                });
            }).pipe(
                repeat({
                    delay: () => {
                        const position = positionAt(estimate, Date.now()) ?? 0;
                        // The moment the line crosses into the next whole slot or block.
                        return timer(Math.max(1, (Math.floor(position) + 1 - position) / positionsPerMs));
                    },
                }),
                distinctUntilChanged((previous, next) => previous.position === next.position)
            );
        }),
        untilStopped(clock)
    );
}

/**
 * The slot or block the chain's clock places it at while the clock is `tracking`: what each websocket's and wallet's
 * pool measures its subscriptions' lag against. It follows the clock once the clock is given.
 *
 * @param clock$ The chain's clock, once it is started.
 * @returns The slot or block, at each slot or block, while the clock is trusted.
 */
export const trackedPosition$ = (clock$: Observable<ChainClock>): Observable<bigint> =>
    clock$.pipe(
        switchMap((clock) => chainPositionEstimateOf$(clock)),
        filter(({ trusted }) => trusted),
        map(({ position }) => BigInt(position))
    );

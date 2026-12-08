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
    Subject,
    switchMap,
    take,
    takeWhile,
    timer,
    withLatestFrom,
} from 'rxjs';
import {
    checkTransportSupport,
    type ConnectedReadClients,
    type RpcConnection,
} from '../proofRequest/connectedRead.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import {
    dueOn,
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { dataOnEntry$, heldAcrossMoves, stateOf$, type StartedMachine, withOutcome } from '../utils/machines.js';
import {
    type ChainClockFittedSample,
    ChainClockGraph,
    ChainClockSampleGraph,
    type ChainClockSampleState,
    type ChainClockState,
} from './chainClock.js';

/** A state of the clock but `closed`: one that carries an estimate. */
export type LiveChainClockState = Exclude<ChainClockState, { node: 'closed' }>;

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

/** How a landed sample changes the estimate, as the transition it takes, and the estimate it leaves. */
export type ChainClockSampleOutcome = {
    outcome: 'sampleGaveRate' | 'sampleLeftRateUnknown' | 'sampleSetAside';
    data: ChainClockEstimate;
};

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

/** The moment on our clock a sample is taken at: midway through its round trip. */
const midpointOf = ({ sentAt, receivedAt }: ChainClockFittedSample): number => (sentAt + receivedAt) / 2;

/** The estimate's line: the fields fitted to its samples. */
type ChainClockLine = Pick<
    ChainClockEstimate,
    'meanAt' | 'meanPosition' | 'positionsPerMs' | 'spreadOfSampleTimes' | 'totalWeight' | 'residualScale'
>;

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
 * wide. Without a rate yet, each counts its reading alone. There is no line
 * while the samples say the chain stood still or went back.
 *
 * @param samples The samples, oldest first.
 * @param positionsPerMs The rate the samples' round trips are weighted at, if known.
 * @returns The line's fields of the estimate, all `undefined` while there is no line.
 */
function weightedLineThrough(samples: ChainClockFittedSample[], positionsPerMs: number | undefined): ChainClockLine {
    if (samples.length < 2) return NO_LINE;
    const points = samples.map((sample) => {
        const roundTripPositions = positionsPerMs === undefined ? 0 : positionsPerMs * (sample.receivedAt - sample.sentAt);
        return {
            at: midpointOf(sample),
            position: sample.position,
            weight: 1 / (WHOLE_POSITION_VARIANCE + roundTripPositions ** 2 / 12),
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
 * at that rate.
 *
 * @param estimate The estimate.
 * @param samples The samples to fit, oldest first.
 * @returns The estimate fitted to `samples`.
 */
function fittedTo(estimate: ChainClockEstimate, samples: ChainClockFittedSample[]): ChainClockEstimate {
    const first = weightedLineThrough(samples, undefined);
    return {
        ...estimate,
        samples,
        ...(first.positionsPerMs === undefined ? first : weightedLineThrough(samples, first.positionsPerMs)),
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
 * How far off, in slots or blocks, the estimate's position may be at `now`:
 * the line's uncertainty there, which grows with the distance from the
 * samples' weighted mean moment.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The band, or `undefined` while there is no line.
 */
export function bandAt(estimate: ChainClockEstimate, now: number): number | undefined {
    const { meanAt, spreadOfSampleTimes, totalWeight, residualScale } = estimate;
    if (
        meanAt === undefined ||
        spreadOfSampleTimes === undefined ||
        totalWeight === undefined ||
        residualScale === undefined
    )
        return undefined;
    return Math.sqrt(residualScale * (1 / totalWeight + (now - meanAt) ** 2 / spreadOfSampleTimes));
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
    if (
        meanAt === undefined ||
        spreadOfSampleTimes === undefined ||
        totalWeight === undefined ||
        residualScale === undefined
    )
        return Infinity;
    // band^2 = residualScale * (1 / totalWeight + d^2 / spread), solved for d, the distance from the mean moment.
    const squared = spreadOfSampleTimes * (band ** 2 / residualScale - 1 / totalWeight);
    if (squared <= 0) return 0;
    return Math.max(0, meanAt + Math.sqrt(squared) - now);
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
export function positionReached$(clock: StartedMachine<ChainClockState>): Observable<number> {
    return clock.state$.pipe(
        filter(isLive),
        map((state) => positionReachedAt(estimateOf(state.data), Date.now())),
        filter((position): position is number => position !== undefined),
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
 *   newest sample's round trip so the sample lands in time. That takes
 *   longer the more samples agree with the line.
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
 * The estimate a landed sample leaves, and the transition it takes: the
 * rate given (`sampleGaveRate`) once the estimate says where the chain is
 * within one slot or block, not yet (`sampleLeftRateUnknown`) before then.
 *
 * - While the estimate says where the chain is within one position, a
 *   sample the line cannot explain is set aside once. It cannot be
 *   explained when it is further from the line than the furthest of the
 *   line's own samples (at least the half position a whole-number reading
 *   may fall from it), plus the line's uncertainty there, plus half the
 *   sample's round trip in positions. A second in a row means the chain or
 *   our clock really moved: the line restarts from the two.
 * - Otherwise the sample is added and the line fitted again, so it grows
 *   more certain with every sample that agrees.
 * - Before then, a sample behind the newest restarts from it: the chain
 *   never goes back, the node answering does.
 *
 * @param estimate The estimate it lands on.
 * @param sample The sample.
 * @returns The transition, and the estimate after it.
 */
export function estimateAfterSample(estimate: ChainClockEstimate, sample: ChainClockSample): ChainClockSampleOutcome {
    const taken: ChainClockEstimate = {
        ...estimate,
        samplesTaken: estimate.samplesTaken + 1,
        failedSamples: 0,
        error: '',
    };
    const fitted: ChainClockFittedSample = { position: sample.position, sentAt: sample.sentAt, receivedAt: sample.receivedAt };
    const outcomeOf = (data: ChainClockEstimate): ChainClockSampleOutcome => ({
        outcome: withinOnePosition(data, sample.receivedAt) ? 'sampleGaveRate' : 'sampleLeftRateUnknown',
        data,
    });

    const at = midpointOf(fitted);
    const predicted = positionAt(estimate, at);
    const band = bandAt(estimate, at);
    const { positionsPerMs } = estimate;
    if (predicted !== undefined && band !== undefined && positionsPerMs !== undefined && band <= ONE_POSITION) {
        const furthest = estimate.samples.reduce(
            (most, line) => Math.max(most, Math.abs(line.position - (positionAt(estimate, midpointOf(line)) ?? line.position))),
            HALF_POSITION
        );
        const allowed = furthest + band + (positionsPerMs * (sample.receivedAt - sample.sentAt)) / 2;
        if (Math.abs(sample.position - predicted) > allowed) {
            if (estimate.setAside === undefined) return { outcome: 'sampleSetAside', data: { ...taken, setAside: fitted } };
            return outcomeOf(fittedTo({ ...taken, setAside: undefined }, [estimate.setAside, fitted]));
        }
        return outcomeOf(fittedTo({ ...taken, setAside: undefined }, [...estimate.samples, fitted]));
    }

    const newest = estimate.samples.at(-1);
    const samples = newest !== undefined && fitted.position < newest.position ? [fitted] : [...estimate.samples, fitted];
    return outcomeOf(fittedTo({ ...taken, setAside: undefined }, samples));
}

/** What the clock's sample is doing, as the clock's transitions take it. */
type SampleEvent =
    | { outcome: 'reading' }
    | { outcome: 'waiting'; waitingOn: string[] }
    | { outcome: 'failed'; error: string }
    | { outcome: 'landed'; sample: ChainClockSample };

/**
 * What a state of the clock's sample means to the clock.
 *
 * @param state The sample's state.
 * @returns The event, or `undefined` for a state the clock does not move on.
 */
function sampleEventOf(state: ChainClockSampleState): SampleEvent | undefined {
    switch (state.node) {
        case 'loading':
            return { outcome: 'reading' };
        case 'waitingForConnectionWhileLoading':
            return { outcome: 'waiting', waitingOn: state.data.waitingOn };
        case 'failedWhileLoading':
            return { outcome: 'failed', error: state.data.error };
        case 'current': {
            const { position, sentAt, receivedAt } = state.data;
            return position === undefined ? undefined : { outcome: 'landed', sample: { position, sentAt, receivedAt } };
        }
        default:
            return undefined;
    }
}

/**
 * The estimate's fields of a state's data, without what only
 * `waitingForConnection` carries.
 *
 * @param data A live state's data.
 * @returns The estimate.
 */
function estimateOf(data: LiveChainClockState['data']): ChainClockEstimate {
    const { waitingOn: _waitingOn, ...estimate } = data as ChainClockEstimate & { waitingOn?: string[] };
    return estimate;
}

/** Whether a state of the clock carries an estimate. */
const isLive = (state: ChainClockState): state is LiveChainClockState => state.node !== 'closed';

/** How a chain's clock samples the chain. */
export interface ChainClockOptions {
    /** The chain the samples are read through. */
    needs: RpcConnection[];
    /** Which transports the samples may go through, and which first. */
    transportSupport: ApiMethodTransportSupport;
    /** The read of the chain's position, given the clients: its slot or block, once. */
    readPosition: (clients: ConnectedReadClients) => Observable<number>;
    /** How long a failed sample waits before reading again. */
    backoff?: ReadRetryBackoff;
}

/**
 * Starts a chain's clock: samples the chain's position, each sample a
 * read-through machine made when it is due and closed when it lands, and
 * fits the estimate to them (`ChainClockGraph`).
 *
 * @param connections The two chains, with their running connectivity machines.
 * @param options What the samples read, through which transports.
 * @returns The running machine; its live nodes carry the estimate. Its control:
 *   - `close()`: moves the machine to `closed`, and closes the sample in flight.
 * @throws When the configuration cannot serve `options.transportSupport` (`apiMethodTransportSupport.ts`).
 */
export function startChainClockMachine(connections: ChainConnections, options: ChainClockOptions) {
    const { needs, transportSupport, readPosition, backoff } = options;
    checkTransportSupport(connections, 'calls', needs, transportSupport);
    const close$ = new Subject<void>();
    const started$ = new ReplaySubject<StartedMachine<ChainClockState>>(1);
    const state$ = stateOf$(started$);
    const live$ = state$.pipe(filter(isLive));

    // One sample per sample landed: due when the estimate it landed on says, and kept, with its own waits and
    // retries, while the clock moves on its waits and failures.
    const sampleEvent$: Observable<SampleEvent> = live$.pipe(
        distinctUntilChanged((previous, next) => previous.data.samplesTaken === next.data.samplesTaken),
        switchMap((state) =>
            timer(msUntilNextSample(estimateOf(state.data), Date.now())).pipe(
                switchMap(() =>
                    defer(() => {
                        const sample = startReadThroughConnectionsMachine(ChainClockSampleGraph, {
                            connections,
                            read: (clients) =>
                                defer(() => {
                                    const sentAt = Date.now();
                                    return readPosition(clients).pipe(
                                        map((position) => ({ position, sentAt, receivedAt: Date.now() }))
                                    );
                                }),
                            // A sample is read once.
                            refreshOn: () => dueOn(NEVER),
                            needs,
                            transportSupport,
                            backoff,
                        });
                        return sample.state$.pipe(
                            takeWhile((sampleState) => sampleState.node !== 'current', true),
                            map(sampleEventOf),
                            filter((event): event is SampleEvent => event !== undefined),
                            finalize(() => sample.close())
                        );
                    })
                )
            )
        ),
        heldAcrossMoves()
    );

    // The estimate the landed sample leaves, worked out on the estimate it landed on.
    const landed$ = withOutcome(sampleEvent$, 'landed').pipe(
        withLatestFrom(live$),
        map(([{ sample }, state]) => estimateAfterSample(estimateOf(state.data), sample))
    );
    // The connection back, with the clock waiting for it, and whether the estimate it kept has a rate.
    const restored$ = withOutcome(sampleEvent$, 'reading').pipe(
        withLatestFrom(live$),
        filter(([, state]) => state.node === 'waitingForConnection'),
        map(([, state]) => estimateOf(state.data))
    );
    // The band reaching the tolerance, timed from each entry into `tracking`.
    const bandPastTolerance$ = dataOnEntry$(state$, 'tracking').pipe(
        switchMap((data) => {
            const ms = msUntilBandPastTolerance(estimateOf(data), Date.now());
            return Number.isFinite(ms) ? timer(ms) : NEVER;
        }),
        take(1)
    );

    const machine = ChainClockGraph.implement({
        sampleGaveRate: {
            $: () => withOutcome(landed$, 'sampleGaveRate'),
            next: ({ data }) => data,
        },
        sampleLeftRateUnknown: {
            $: () => withOutcome(landed$, 'sampleLeftRateUnknown'),
            next: ({ data }) => data,
        },
        sampleSetAside: {
            $: () => withOutcome(landed$, 'sampleSetAside'),
            next: ({ data }) => data,
        },
        sampleFailed: {
            $: () => withOutcome(sampleEvent$, 'failed').pipe(withLatestFrom(live$)),
            next: ([{ error }, state]) => {
                const estimate = estimateOf(state.data);
                return { ...estimate, failedSamples: estimate.failedSamples + 1, error };
            },
        },
        bandPastTolerance: {
            $: () => bandPastTolerance$.pipe(withLatestFrom(live$)),
            next: ([, state]) => estimateOf(state.data),
        },
        connectionLost: {
            $: () => withOutcome(sampleEvent$, 'waiting').pipe(withLatestFrom(live$)),
            next: ([{ waitingOn }, state]) => ({ ...estimateOf(state.data), waitingOn }),
        },
        connectionsChanged: {
            $: () => withOutcome(sampleEvent$, 'waiting').pipe(withLatestFrom(live$)),
            next: ([{ waitingOn }, state]) => ({ ...estimateOf(state.data), waitingOn }),
        },
        connectionRestoredWithRateKnown: {
            $: () => restored$.pipe(filter((estimate) => estimate.positionsPerMs !== undefined)),
            next: (estimate) => estimate,
        },
        connectionRestoredWithRateUnknown: {
            $: () => restored$.pipe(filter((estimate) => estimate.positionsPerMs === undefined)),
            next: (estimate) => estimate,
        },
        close: {
            $: () => close$,
            next: () => ({}),
        },
    });

    const running = machine.close().start('unsynced');
    started$.next(running);

    return Object.assign(running, { close: () => close$.next() });
}

/** A running chain clock, with `close()`. */
export type ChainClock = ReturnType<typeof startChainClockMachine>;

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
 * with no request. Nothing while the clock has no rate or is closed; while
 * `stale` or waiting for a connection it still answers, untrusted.
 *
 * @param clock The chain's clock.
 * @returns The estimate, at each slot or block.
 */
export function chainPositionEstimateOf$(clock: StartedMachine<ChainClockState>): Observable<ChainPositionEstimate> {
    return clock.state$.pipe(
        switchMap((state) => {
            if (!isLive(state)) return EMPTY;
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
        })
    );
}

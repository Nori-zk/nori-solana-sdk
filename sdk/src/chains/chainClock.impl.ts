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
    type ProofRequestConnections,
    type RpcConnection,
} from '../proofRequest/connectedRead.js';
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

/** The span the fitted samples must cover for the positions between them to give the chain's rate. */
const MIN_RATE_SPAN_MS = 2_000;
/** The shortest a sample may be put off, however uncertain the estimate is. */
const MIN_SAMPLE_MS = 500;
/** The longest a sample may be put off, however certain the estimate is. */
const MAX_SAMPLE_MS = 60_000;
/** How many samples the line is fitted to: the newest ones, so a slow change in the chain's rate is followed. */
const MAX_FITTED_SAMPLES = 16;
/** How many of the latest round trips the shortest one is taken from. */
const RECENT_ROUND_TRIPS = 8;
/** How far off, in slots or blocks, the estimate may be while the clock is `tracking`. */
const TOLERANCE_POSITIONS = 2;
/** How far off, in slots or blocks, the estimate may grow before the next sample goes: half the tolerance, so it lands in time. */
const SAMPLE_AT_POSITIONS = 1;
/** The smallest spread of the samples about the line, in slots or blocks: a whole position read off a continuous one. */
const QUANTIZATION_SD = 1 / Math.sqrt(12);
/** How many standard deviations from the line a sample may fall before the line cannot explain it. */
const MISS_SDS = 4;
/**
 * A sample whose round trip is longer than twice the recent shortest, plus
 * this, leaves too wide a window for when the chain was read: it is set
 * aside. A request that waited for its turn at the endpoint is one.
 */
const ROUND_TRIP_SLACK_MS = 100;

/**
 * The shortest of the latest round trips, in ms.
 *
 * @param estimate The estimate.
 * @returns The shortest round trip, or `undefined` before any sample landed.
 */
const shortestRoundTripMs = (estimate: ChainClockEstimate): number | undefined =>
    estimate.roundTripsMs.length === 0 ? undefined : Math.min(...estimate.roundTripsMs);

/** The estimate's line: the fields fitted to its samples. */
type ChainClockLine = Pick<
    ChainClockEstimate,
    'meanAt' | 'meanPosition' | 'positionsPerMs' | 'spreadOfSampleTimes' | 'residualSd'
>;

/**
 * The least-squares line through the samples: the chain's position against
 * our clock. There is none while the samples span less than 2 s, or say the
 * chain stood still or went back.
 *
 * @param samples The samples, oldest first.
 * @returns The line's fields of the estimate, `undefined` while there is no line.
 */
function lineThrough(samples: ChainClockFittedSample[]): ChainClockLine {
    const none: ChainClockLine = {
        meanAt: undefined,
        meanPosition: undefined,
        positionsPerMs: undefined,
        spreadOfSampleTimes: undefined,
        residualSd: undefined,
    };
    const count = samples.length;
    if (count < 2 || samples[count - 1].at - samples[0].at < MIN_RATE_SPAN_MS) return none;
    const meanAt = samples.reduce((sum, { at }) => sum + at, 0) / count;
    const meanPosition = samples.reduce((sum, { position }) => sum + position, 0) / count;
    const spreadOfSampleTimes = samples.reduce((sum, { at }) => sum + (at - meanAt) ** 2, 0);
    const covariance = samples.reduce((sum, { at, position }) => sum + (at - meanAt) * (position - meanPosition), 0);
    const positionsPerMs = covariance / spreadOfSampleTimes;
    if (!(positionsPerMs > 0)) return none;
    const squaredResiduals = samples.reduce(
        (sum, { at, position }) => sum + (position - (meanPosition + positionsPerMs * (at - meanAt))) ** 2,
        0
    );
    // Two samples lie on their line exactly, which says nothing of how far the chain strays from it.
    const residualSd = Math.max(count > 2 ? Math.sqrt(squaredResiduals / (count - 2)) : 0, QUANTIZATION_SD);
    return { meanAt, meanPosition, positionsPerMs, spreadOfSampleTimes, residualSd };
}

/**
 * The estimate with its samples replaced and its line fitted to them.
 *
 * @param estimate The estimate.
 * @param samples The samples to fit, oldest first.
 * @returns The estimate fitted to `samples`.
 */
const fittedTo = (estimate: ChainClockEstimate, samples: ChainClockFittedSample[]): ChainClockEstimate => ({
    ...estimate,
    samples,
    ...lineThrough(samples),
});

/**
 * The position the estimate says the chain is at, at `now`, as a real
 * number: the whole slot or block it is in is its floor.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The position, or `undefined` while the rate is not known.
 */
export function positionAt(estimate: ChainClockEstimate, now: number): number | undefined {
    const { meanAt, meanPosition, positionsPerMs } = estimate;
    if (meanAt === undefined || meanPosition === undefined || positionsPerMs === undefined) return undefined;
    return meanPosition + positionsPerMs * (now - meanAt);
}

/**
 * How far off, in slots or blocks, the estimate's position may be at `now`:
 * the line's uncertainty there, which grows with the distance from the
 * samples' mean moment, plus half the shortest round trip in slots or
 * blocks, which bounds when each sample was read.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The band, or `undefined` while the rate is not known.
 */
export function bandAt(estimate: ChainClockEstimate, now: number): number | undefined {
    const { meanAt, positionsPerMs, spreadOfSampleTimes, residualSd } = estimate;
    if (
        meanAt === undefined ||
        positionsPerMs === undefined ||
        spreadOfSampleTimes === undefined ||
        residualSd === undefined
    )
        return undefined;
    const ofLine = residualSd * Math.sqrt(1 / estimate.samples.length + (now - meanAt) ** 2 / spreadOfSampleTimes);
    return ofLine + (positionsPerMs * (shortestRoundTripMs(estimate) ?? 0)) / 2;
}

/**
 * How long from `now` until the estimate's band grows to `band`.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @param band The band, in slots or blocks.
 * @returns The ms left: 0 once it is there, `Infinity` while the rate is not known.
 */
function msUntilBand(estimate: ChainClockEstimate, now: number, band: number): number {
    const { meanAt, positionsPerMs, spreadOfSampleTimes, residualSd } = estimate;
    if (
        meanAt === undefined ||
        positionsPerMs === undefined ||
        spreadOfSampleTimes === undefined ||
        residualSd === undefined
    )
        return Infinity;
    // band = residualSd * sqrt(1/n + d^2 / spread) + sync, solved for d, the distance from the mean moment.
    const sync = (positionsPerMs * (shortestRoundTripMs(estimate) ?? 0)) / 2;
    const ratio = (band - sync) / residualSd;
    const squared = ratio ** 2 - 1 / estimate.samples.length;
    if (ratio <= 0 || squared <= 0) return 0;
    return Math.max(0, meanAt + Math.sqrt(spreadOfSampleTimes * squared) - now);
}

/**
 * How long from `now` until the estimate stops saying where the chain is
 * within tolerance: what takes `tracking` to `stale`.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The ms left: 0 once past, `Infinity` while the rate is not known.
 */
export const msUntilBandPastTolerance = (estimate: ChainClockEstimate, now: number): number =>
    msUntilBand(estimate, now, TOLERANCE_POSITIONS);

/**
 * How long from `now` until the next sample is due. With no rate yet, the
 * next goes 2 s after the newest, so two give a rate; after a set-aside
 * sample, as soon as allowed, to settle whether the line still holds;
 * otherwise once the band reaches half the tolerance, which takes longer the
 * more samples agree with the line. Between 500 ms and 60 s, the first
 * sample at once.
 *
 * @param estimate The estimate.
 * @param now The moment on our clock.
 * @returns The ms to wait.
 */
export function msUntilNextSample(estimate: ChainClockEstimate, now: number): number {
    if (estimate.positionsPerMs === undefined) {
        const newest = estimate.setAside ?? estimate.samples.at(-1);
        return newest === undefined ? 0 : Math.max(MIN_SAMPLE_MS, newest.at + MIN_RATE_SPAN_MS - now);
    }
    if (estimate.setAside !== undefined) return MIN_SAMPLE_MS;
    return Math.min(Math.max(msUntilBand(estimate, now, SAMPLE_AT_POSITIONS), MIN_SAMPLE_MS), MAX_SAMPLE_MS);
}

/**
 * The estimate a landed sample leaves, and the transition it takes.
 *
 * - A round trip far longer than the recent shortest leaves too wide a
 *   window for when the chain was read: the sample is set aside, and only
 *   its round trip is kept.
 * - A sample the line cannot explain (further from it than 4 standard
 *   deviations, and than the tolerance) is set aside once. A second in a row
 *   means the chain or our clock really moved: the line restarts from the
 *   two.
 * - Otherwise the sample is added and the line fitted again, so it grows
 *   more certain with every sample that agrees.
 * - With no rate yet, a sample behind the newest restarts from it: the
 *   chain never goes back, the node answering does.
 *
 * @param estimate The estimate it lands on.
 * @param sample The sample.
 * @returns The transition, and the estimate after it.
 */
export function estimateAfterSample(estimate: ChainClockEstimate, sample: ChainClockSample): ChainClockSampleOutcome {
    const roundTripMs = sample.receivedAt - sample.sentAt;
    const roundTripsMs = [...estimate.roundTripsMs, roundTripMs].slice(-RECENT_ROUND_TRIPS);
    const taken: ChainClockEstimate = {
        ...estimate,
        roundTripsMs,
        samplesTaken: estimate.samplesTaken + 1,
        failedSamples: 0,
        error: '',
    };
    if (roundTripMs > 2 * Math.min(...roundTripsMs) + ROUND_TRIP_SLACK_MS) return { outcome: 'sampleSetAside', data: taken };

    const point: ChainClockFittedSample = { position: sample.position, at: (sample.sentAt + sample.receivedAt) / 2 };
    const outcomeOf = (data: ChainClockEstimate): ChainClockSampleOutcome => ({
        outcome: data.positionsPerMs === undefined ? 'sampleLeftRateUnknown' : 'sampleGaveRate',
        data,
    });

    const predicted = positionAt(estimate, point.at);
    const band = bandAt(estimate, point.at);
    if (predicted !== undefined && band !== undefined && estimate.residualSd !== undefined) {
        const allowed = Math.max(TOLERANCE_POSITIONS, MISS_SDS * Math.sqrt(estimate.residualSd ** 2 + band ** 2));
        if (Math.abs(sample.position - predicted) > allowed) {
            if (estimate.setAside === undefined) return { outcome: 'sampleSetAside', data: { ...taken, setAside: point } };
            return outcomeOf(fittedTo({ ...taken, setAside: undefined }, [estimate.setAside, point]));
        }
        return outcomeOf(fittedTo({ ...taken, setAside: undefined }, [...estimate.samples, point].slice(-MAX_FITTED_SAMPLES)));
    }

    const newest = estimate.samples.at(-1);
    const samples = newest !== undefined && point.position < newest.position ? [point] : [...estimate.samples, point];
    return outcomeOf(fittedTo({ ...taken, setAside: undefined }, samples.slice(-MAX_FITTED_SAMPLES)));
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
export function startChainClockMachine(connections: ProofRequestConnections, options: ChainClockOptions) {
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

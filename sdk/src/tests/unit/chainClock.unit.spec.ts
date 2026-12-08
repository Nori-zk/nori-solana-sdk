import {
    bandAt,
    type ChainClockEstimate,
    estimateAfterSample,
    msUntilBandPastTolerance,
    msUntilNextSample,
    positionAt,
    positionReachedAt,
} from '../../chains/chainClock.impl.js';
import { createRandom } from '../testUtils.js';

/** An estimate with no sample yet: the clock's `unsynced` defaults. */
const UNSYNCED: ChainClockEstimate = {
    samples: [],
    setAside: undefined,
    meanAt: undefined,
    meanPosition: undefined,
    positionsPerMs: undefined,
    spreadOfSampleTimes: undefined,
    totalWeight: undefined,
    residualScale: undefined,
    samplesTaken: 0,
    failedSamples: 0,
    error: '',
};

/** Where the simulated chains start on our clock. */
const START = 1_700_000_000_000;

/** Solana's slot time, Ethereum's block time, and a local node set to its own. */
const SOLANA_SLOT_MS = 400;
const ETHEREUM_BLOCK_MS = 12_000;
const LOCAL_SLOT_MS = 250;

/**
 * A chain moving one slot or block every `tickMs` on our clock, its node
 * answering with the one it is in, minus up to `lumpPositions` at random:
 * finality moving on in lumps.
 *
 * @param tickMs The chain's slot or block time.
 * @param lumpPositions How far behind its node may answer, at most.
 * @param seed The random seed.
 * @returns The position its node answers with at a moment on our clock.
 */
function chain(tickMs: number, lumpPositions = 0, seed = 1) {
    const random = createRandom(seed);
    return (at: number) => Math.floor((at - START) / tickMs) - random(lumpPositions + 1);
}

/**
 * Runs the clock's sampling against a chain: each sample goes when the
 * estimate says it is due, and takes `roundTripMs`.
 *
 * @param positionOf The chain.
 * @param count How many samples.
 * @param roundTripMs Each sample's round trip.
 * @returns The estimate after them, each gap before a sample, and each outcome.
 */
function sampled(positionOf: (at: number) => number, count: number, roundTripMs = 50) {
    let estimate = UNSYNCED;
    let now = START;
    const gaps: number[] = [];
    const outcomes: string[] = [];
    for (let taken = 0; taken < count; taken++) {
        const gap = msUntilNextSample(estimate, now);
        gaps.push(gap);
        const sentAt = now + gap;
        const receivedAt = sentAt + roundTripMs;
        const result = estimateAfterSample(estimate, { position: positionOf(sentAt + roundTripMs / 2), sentAt, receivedAt });
        estimate = result.data;
        outcomes.push(result.outcome);
        now = receivedAt;
    }
    return { estimate, gaps, outcomes, now };
}

/**
 * How far off the estimate's rate is, against the chain's true rate, as a share of it.
 *
 * @param estimate The estimate.
 * @param tickMs The chain's slot or block time.
 * @returns The relative error; `Infinity` while there is no rate.
 */
const relativeRateError = (estimate: ChainClockEstimate, tickMs: number) =>
    estimate.positionsPerMs === undefined ? Infinity : Math.abs(estimate.positionsPerMs * tickMs - 1);

describe('the chain clock: learning the tick', () => {
    test('with no sample yet, the first goes at once', () => {
        expect(msUntilNextSample(UNSYNCED, START)).toBe(0);
    });

    test('one sample leaves the rate unknown, and the next waits as long as the time since the first', () => {
        const positionOf = chain(SOLANA_SLOT_MS);
        const first = estimateAfterSample(UNSYNCED, { position: positionOf(START + 25), sentAt: START, receivedAt: START + 50 });
        expect(first.outcome).toBe('sampleLeftRateUnknown');
        expect(first.data.positionsPerMs).toBeUndefined();
        // The first sample is placed midway through its round trip, at START + 25.
        expect(msUntilNextSample(first.data, START + 1_000)).toBe(975);
    });

    test('until the clock places the chain within one position, each wait is at least the one before: they double until the samples show the chain moving', () => {
        const { gaps, outcomes } = sampled(chain(ETHEREUM_BLOCK_MS), 12);
        const untilSynced = outcomes.findIndex((outcome) => outcome === 'sampleGaveRate');
        expect(untilSynced).toBeGreaterThan(0);
        const waitsBeforeSync = gaps.slice(1, untilSynced + 1);
        waitsBeforeSync.slice(1).forEach((gap, index) => expect(gap).toBeGreaterThanOrEqual(waitsBeforeSync[index]));
    });

    test.each([
        ['Solana', SOLANA_SLOT_MS],
        ['Ethereum', ETHEREUM_BLOCK_MS],
        ['a local node set to its own slot time', LOCAL_SLOT_MS],
    ])('it learns %s\'s tick with nothing configured: the clock ends tracking at the chain\'s own rate', (_name, tickMs) => {
        const { estimate, outcomes } = sampled(chain(tickMs), 30);
        expect(outcomes).toContain('sampleGaveRate');
        expect(outcomes.at(-1)).toBe('sampleGaveRate');
        expect(relativeRateError(estimate, tickMs)).toBeLessThan(0.01);
    });

    test('the waits before the clock places the chain scale with the chain\'s tick: a slow chain is not sampled faster than it moves needs', () => {
        const fast = sampled(chain(SOLANA_SLOT_MS), 30);
        const slow = sampled(chain(ETHEREUM_BLOCK_MS), 30);
        expect(slow.gaps.at(-1) ?? 0).toBeGreaterThan(fast.gaps.at(-1) ?? 0);
    });
});

describe('the chain clock estimate', () => {
    test('on a steady chain the samples agree, and once tracking they come further apart, with no cap', () => {
        const { outcomes, gaps } = sampled(chain(SOLANA_SLOT_MS), 40);
        const synced = outcomes.findIndex((outcome) => outcome === 'sampleGaveRate');
        expect(outcomes.slice(synced).every((outcome) => outcome === 'sampleGaveRate')).toBe(true);
        expect(gaps.at(-1) ?? 0).toBeGreaterThan(gaps[synced + 1]);
    });

    test('the rate converges: it is more exact after many samples than after the first few', () => {
        const positionOf = chain(SOLANA_SLOT_MS, 2, 7);
        const early = sampled(positionOf, 6).estimate;
        const late = sampled(positionOf, 40).estimate;
        expect(relativeRateError(late, SOLANA_SLOT_MS)).toBeLessThan(relativeRateError(early, SOLANA_SLOT_MS));
        expect(relativeRateError(late, SOLANA_SLOT_MS)).toBeLessThan(0.001);
    });

    test('on a chain whose node answers in lumps, the estimate stays within its band of where the chain is', () => {
        const positionOf = chain(SOLANA_SLOT_MS, 3, 3);
        const { estimate, now } = sampled(positionOf, 40);
        const truth = chain(SOLANA_SLOT_MS);
        for (const later of [0, 10_000, 30_000]) {
            const at = now + later;
            const band = bandAt(estimate, at) ?? Infinity;
            // The node answers up to 3 slots behind, 1.5 on average, so the line runs about 1.5 behind the chain.
            expect(Math.abs((positionAt(estimate, at) ?? 0) - (truth(at) - 1.5))).toBeLessThanOrEqual(band + 1);
        }
    });

    test('the band reaches one position only after the next sample is due', () => {
        const { estimate, now } = sampled(chain(SOLANA_SLOT_MS), 15);
        expect(msUntilBandPastTolerance(estimate, now)).toBeGreaterThan(msUntilNextSample(estimate, now));
    });

    test('a sample with a long round trip that agrees is added, and moves the rate less than it would at full weight', () => {
        const { estimate, now } = sampled(chain(SOLANA_SLOT_MS), 15);
        const at = now + 1_000;
        const slow = estimateAfterSample(estimate, { position: chain(SOLANA_SLOT_MS)(at), sentAt: at - 2_000, receivedAt: at + 2_000 });
        expect(slow.outcome).toBe('sampleGaveRate');
        expect(slow.data.samples).toHaveLength(estimate.samples.length + 1);
        expect(relativeRateError(slow.data, SOLANA_SLOT_MS)).toBeLessThan(0.01);
    });

    test('one sample the line cannot explain is set aside, the next goes at once, and the line keeps going', () => {
        const { estimate, now } = sampled(chain(SOLANA_SLOT_MS), 15);
        const at = now + 1_000;
        const stray = estimateAfterSample(estimate, {
            position: Math.floor(positionAt(estimate, at) ?? 0) - 50,
            sentAt: at - 25,
            receivedAt: at + 25,
        });
        expect(stray.outcome).toBe('sampleSetAside');
        expect(stray.data.samples).toEqual(estimate.samples);
        expect(msUntilNextSample(stray.data, at + 25)).toBe(0);
        const next = at + 100;
        const agreeing = estimateAfterSample(stray.data, {
            position: chain(SOLANA_SLOT_MS)(next),
            sentAt: next - 25,
            receivedAt: next + 25,
        });
        expect(agreeing.outcome).toBe('sampleGaveRate');
        expect(agreeing.data.setAside).toBeUndefined();
        expect(agreeing.data.samples).toHaveLength(estimate.samples.length + 1);
    });

    test('two samples in a row the line cannot explain restart it from the two', () => {
        const { estimate, now } = sampled(chain(SOLANA_SLOT_MS), 15);
        // Our clock jumped 10 minutes back: the chain is 1500 slots further on than the line says.
        const jumped = (at: number) => chain(SOLANA_SLOT_MS)(at) + 1_500;
        const first = now + 1_000;
        const once = estimateAfterSample(estimate, { position: jumped(first), sentAt: first - 25, receivedAt: first + 25 });
        expect(once.outcome).toBe('sampleSetAside');
        const second = first + 2_500;
        const twice = estimateAfterSample(once.data, { position: jumped(second), sentAt: second - 25, receivedAt: second + 25 });
        expect(twice.data.samples).toHaveLength(2);
        expect(twice.data.setAside).toBeUndefined();
        expect(Math.abs((positionAt(twice.data, second) ?? 0) - jumped(second))).toBeLessThanOrEqual(1);
    });

    test('before the clock places the chain, a sample behind the newest restarts from it', () => {
        const first = estimateAfterSample(UNSYNCED, { position: 1_000, sentAt: START, receivedAt: START + 50 });
        const behind = estimateAfterSample(first.data, { position: 990, sentAt: START + 2_000, receivedAt: START + 2_050 });
        expect(behind.outcome).toBe('sampleLeftRateUnknown');
        expect(behind.data.samples).toEqual([{ position: 990, sentAt: START + 2_000, receivedAt: START + 2_050 }]);
    });

    test('samples that say the chain stood still give no line', () => {
        const first = estimateAfterSample(UNSYNCED, { position: 1_000, sentAt: START, receivedAt: START + 50 });
        const same = estimateAfterSample(first.data, { position: 1_000, sentAt: START + 3_000, receivedAt: START + 3_050 });
        expect(same.outcome).toBe('sampleLeftRateUnknown');
        expect(same.data.positionsPerMs).toBeUndefined();
    });
});

describe('the newest position the chain\'s node is known to have', () => {
    test('before any sample there is none, and before the clock places the chain it is the newest sample\'s', () => {
        expect(positionReachedAt(UNSYNCED, START)).toBeUndefined();
        const first = estimateAfterSample(UNSYNCED, { position: 1_000, sentAt: START, receivedAt: START + 50 });
        expect(positionReachedAt(first.data, START + 10_000)).toBe(1_000);
    });

    test('while tracking it moves on with the estimate, never past where the chain is', () => {
        const { estimate, now } = sampled(chain(SOLANA_SLOT_MS), 20);
        const truth = chain(SOLANA_SLOT_MS);
        const later = now + 4_000;
        const reached = positionReachedAt(estimate, later) ?? 0;
        expect(reached).toBeGreaterThan(estimate.samples.at(-1)?.position ?? Infinity);
        expect(reached).toBeLessThanOrEqual(truth(later));
    });
});

import {
    bandAt,
    type ChainClockEstimate,
    estimateAfterSample,
    msUntilBandPastTolerance,
    msUntilNextSample,
    positionAt,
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

/**
 * A chain moving one slot every `slotMs` on our clock, its node answering
 * with the slot it is in, minus up to `lumpSlots` slots at random: finality
 * moving on in lumps.
 *
 * @param slotMs The chain's slot time.
 * @param lumpSlots How far behind its node may answer, at most.
 * @param seed The random seed.
 * @returns The position its node answers with at a moment on our clock.
 */
function chain(slotMs: number, lumpSlots = 0, seed = 1) {
    const random = createRandom(seed);
    return (at: number) => Math.floor((at - START) / slotMs) - random(lumpSlots + 1);
}

/**
 * Runs the clock's sampling against a chain: each sample goes when the
 * estimate says it is due, and takes `roundTripMs`.
 *
 * @param positionOf The chain.
 * @param count How many samples.
 * @param roundTripMs Each sample's round trip.
 * @returns The estimate after them, each gap between samples, and each outcome.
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
        const result = estimateAfterSample(
            estimate,
            { position: positionOf(sentAt + roundTripMs / 2), sentAt, receivedAt }
        );
        estimate = result.data;
        outcomes.push(result.outcome);
        now = receivedAt;
    }
    return { estimate, gaps, outcomes, now };
}

describe('the chain clock estimate', () => {
    test('the first sample leaves the rate unknown, and the next, 2 s later, gives it', () => {
        const positionOf = chain(400);
        const first = estimateAfterSample(
            UNSYNCED,
            { position: positionOf(START), sentAt: START, receivedAt: START + 50 }
        );
        expect(first.outcome).toBe('sampleLeftRateUnknown');
        expect(msUntilNextSample(first.data, START + 50)).toBeGreaterThanOrEqual(1_975);
        const at = START + 2_025;
        const second = estimateAfterSample(
            first.data,
            { position: positionOf(at), sentAt: at - 25, receivedAt: at + 25 }
        );
        expect(second.outcome).toBe('sampleGaveRate');
        expect(second.data.positionsPerMs).toBeCloseTo(1 / 400, 3);
    });

    test('on a steady chain the samples agree, come further apart, and reach one a minute', () => {
        const { outcomes, gaps } = sampled(chain(400), 30);
        expect(outcomes.slice(1).every((outcome) => outcome === 'sampleGaveRate')).toBe(true);
        // After the rate is known, each gap is at least the one before, up to the cap.
        const afterRate = gaps.slice(2);
        afterRate.slice(1).forEach((gap, index) => expect(gap).toBeGreaterThanOrEqual(afterRate[index]));
        expect(gaps.at(-1)).toBe(60_000);
    });

    test('the rate converges: it is more exact after many samples than after the first few', () => {
        const positionOf = chain(400, 2, 7);
        const early = sampled(positionOf, 4).estimate;
        const late = sampled(positionOf, 30).estimate;
        const errorOf = (estimate: ChainClockEstimate) => Math.abs((estimate.positionsPerMs ?? 0) - 1 / 400);
        expect(errorOf(late)).toBeLessThan(errorOf(early));
        expect(errorOf(late)).toBeLessThan(1e-6);
    });

    test('on a chain whose node answers in lumps, the estimate stays within its band of where the chain is', () => {
        const positionOf = chain(400, 3, 3);
        const { estimate, now } = sampled(positionOf, 30);
        const truth = chain(400);
        for (const later of [0, 10_000, 30_000, 59_000]) {
            const at = now + later;
            const band = bandAt(estimate, at) ?? Infinity;
            // The node answers up to 3 slots behind, 1.5 on average, so the line runs about 1.5 behind the chain.
            expect(Math.abs((positionAt(estimate, at) ?? 0) - (truth(at) - 1.5))).toBeLessThanOrEqual(band + 1);
            expect(band).toBeLessThanOrEqual(2);
        }
    });

    test('the band reaches the tolerance only after the next sample is due', () => {
        const { estimate, now } = sampled(chain(400), 10);
        expect(msUntilBandPastTolerance(estimate, now)).toBeGreaterThan(
            msUntilNextSample(estimate, now)
        );
    });

    test('one sample the line cannot explain is set aside, and the line keeps going', () => {
        const { estimate, now } = sampled(chain(400), 12);
        const at = now + 1_000;
        const stray = estimateAfterSample(
            estimate,
            { position: Math.floor(positionAt(estimate, at) ?? 0) - 50, sentAt: at - 25, receivedAt: at + 25 }
        );
        expect(stray.outcome).toBe('sampleSetAside');
        expect(stray.data.samples).toEqual(estimate.samples);
        expect(msUntilNextSample(stray.data, at + 25)).toBe(500);
        const next = at + 525;
        const agreeing = estimateAfterSample(
            stray.data,
            { position: chain(400)(next), sentAt: next - 25, receivedAt: next + 25 }
        );
        expect(agreeing.outcome).toBe('sampleGaveRate');
        expect(agreeing.data.setAside).toBeUndefined();
        expect(agreeing.data.samples).toHaveLength(Math.min(estimate.samples.length + 1, 16));
    });

    test('two samples in a row the line cannot explain restart it from the two', () => {
        const { estimate, now } = sampled(chain(400), 12);
        // Our clock jumped 10 minutes back: the chain is 1500 slots further on than the line says.
        const jumped = (at: number) => chain(400)(at) + 1_500;
        const first = now + 1_000;
        const once = estimateAfterSample(
            estimate,
            { position: jumped(first), sentAt: first - 25, receivedAt: first + 25 }
        );
        expect(once.outcome).toBe('sampleSetAside');
        const second = first + 2_500;
        const twice = estimateAfterSample(
            once.data,
            { position: jumped(second), sentAt: second - 25, receivedAt: second + 25 }
        );
        expect(twice.outcome).toBe('sampleGaveRate');
        expect(twice.data.samples).toHaveLength(2);
        expect(Math.abs((positionAt(twice.data, second) ?? 0) - jumped(second))).toBeLessThanOrEqual(1);
    });

    test('a sample whose round trip is far longer than the recent shortest is set aside', () => {
        const { estimate, now } = sampled(chain(400), 8);
        const at = now + 1_000;
        const slow = estimateAfterSample(
            estimate,
            { position: chain(400)(at), sentAt: at - 2_000, receivedAt: at + 2_000 }
        );
        expect(slow.outcome).toBe('sampleSetAside');
        expect(slow.data.samples).toEqual(estimate.samples);
        expect(slow.data.roundTripsMs.at(-1)).toBe(4_000);
    });

    test('with no rate yet, a sample behind the newest restarts from it', () => {
        const first = estimateAfterSample(
            UNSYNCED,
            { position: 1_000, sentAt: START, receivedAt: START + 50 }
        );
        const behind = estimateAfterSample(
            first.data,
            { position: 990, sentAt: START + 2_000, receivedAt: START + 2_050 }
        );
        expect(behind.outcome).toBe('sampleLeftRateUnknown');
        expect(behind.data.samples).toEqual([{ position: 990, at: START + 2_025 }]);
    });
});

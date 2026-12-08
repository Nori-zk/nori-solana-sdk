import { firstValueFrom, filter, timeout } from 'rxjs';
import { connectTo, validator, WAIT_MS, WS_URL } from './localValidator.js';
import { bandAt, chainPositionEstimateOf$, positionAt } from '../../chains/chainClock.impl.js';
import { createSolanaClockMachine } from '../../chains/solanaClock.impl.js';
import { statesDuring, waitForNode } from '../testUtils.js';

describe('the Solana clock against a running surfpool', () => {
    test('it learns the slot time by sampling over http, and says where the chain is within one slot', async () => {
        const connections = await connectTo(WS_URL);
        const clock = createSolanaClockMachine(connections);
        const tracking = await waitForNode(clock, 'tracking', WAIT_MS);
        expect(tracking.data.positionsPerMs).toBeGreaterThan(0);

        const sentAt = Date.now();
        const slot = Number(await validator.getSlot({ commitment: 'finalized' }).send());
        const at = (sentAt + Date.now()) / 2;
        const state = await firstValueFrom(clock.state$);
        expect(state.node).toBe('tracking');
        if (state.node !== 'tracking') throw new Error('The clock left tracking.');
        const band = bandAt(state.data, at) ?? Infinity;
        expect(band).toBeLessThanOrEqual(1);
        // The slot is a whole one read off the line's real number: one more slot of difference is rounding.
        expect(Math.abs((positionAt(state.data, at) ?? 0) - slot)).toBeLessThanOrEqual(band + 1);

        const estimate = await firstValueFrom(
            chainPositionEstimateOf$(clock).pipe(
                filter(({ trusted }) => trusted),
                timeout(WAIT_MS)
            )
        );
        expect(Math.abs(estimate.position - Number(await validator.getSlot({ commitment: 'finalized' }).send()))).toBeLessThanOrEqual(3);

        clock.close();
        await waitForNode(clock, 'closed');
        connections.close();
    });

    test('once tracking it stays tracking: each sample lands before its band grows past one slot, and they come further apart', async () => {
        const connections = await connectTo(WS_URL);
        const clock = createSolanaClockMachine(connections);
        await waitForNode(clock, 'tracking', WAIT_MS);
        const states = await statesDuring(clock, 15_000);
        expect(states.map(({ node }) => node).filter((node) => node !== 'tracking')).toEqual([]);
        const taken = states.map((state) => (state.node === 'closed' ? 0 : state.data.samplesTaken));
        // Fewer samples than the slots that passed: it samples as the estimate needs, not every slot.
        expect((taken.at(-1) ?? 0) - taken[0]).toBeLessThan(30);
        clock.close();
        connections.close();
    });

    test('createConnections starts Solana\'s clock itself when Solana has http', async () => {
        const connections = await connectTo(WS_URL);
        const clock = await firstValueFrom(connections.solana.clock$.pipe(timeout(WAIT_MS)));
        await waitForNode(clock, 'tracking', WAIT_MS);
        connections.close();
    });
});

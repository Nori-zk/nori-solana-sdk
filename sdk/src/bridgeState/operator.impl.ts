import { type RunningMachineSet } from '@yaw-rx/ystate';
import {
    distinctUntilChanged,
    filter,
    map,
    merge,
    NEVER,
    type Observable,
    of,
    ReplaySubject,
    share,
    skip,
    switchMap,
    take,
    timer,
} from 'rxjs';
import {
    rpcDependencyBecameUnavailable$,
    unavailableRpcDependencies$,
} from '../proofRequest/connectedRead.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import { type BridgeUpdate } from '../rpc/solana/bridgeUpdates.js';
import { currentNode$ } from '../utils/machines.js';
import { OperatorGraph } from './operator.js';
import { type RecentBridgeUpdatesGraph } from './recentBridgeUpdates.js';
import { isNode, nodeDataOnEntry$ } from '@yaw-rx/ystate/selectors';

/**
 * The complete cycles needed before the standard deviation is trusted and lagging can be entered.
 * Ten samples take eleven updates, about 2h45m at one update every 15 minutes, which is well inside a
 * default node's history (roughly 7 to 15 hours on mainnet), so a healthy bridge always has block
 * times for them. Null block times on the newest updates therefore mean no update for hours, and
 * count as lagging.
 */
export const LAGGING_MIN_SAMPLES = 10;

/**
 * The upper bound on the cycles the mean and standard deviation are taken over (LAGGING_MIN_SAMPLES is
 * the lower bound): only the most recent cycles up to this bound are used, so the usual time follows
 * recent behaviour.
 */
export const LAGGING_MAX_SAMPLES = 50;

/** How many standard deviations past the mean the next update must be to count as lagging. */
const LAGGING_DEVIATIONS = 2;

/**
 * How often, while lagging, offAverageMs$ and offAverageSd$ give how far past the mean the next update is,
 * in milliseconds and in standard deviations, both from the same tick.
 */
const OFF_AVERAGE_EMITS_EVERY_MS = 1000;

/** What the recent bridge updates say about the operators, for one set of updates. */
interface OperatorReading {
    /** At least one complete cycle has been seen. */
    cycleSeen: boolean;
    /** The ensemble has LAGGING_MIN_SAMPLES members, so lagging exists. */
    laggingExists: boolean;
    /** The newest update has no block time: it is outside the node's history. */
    newestOutsideHistory: boolean;
    /** The newest update's signature. */
    newestSignature: string | undefined;
    /** When the next update is due: the last landing with a time plus the mean. 0 when no landing has a time. */
    dueAtMs: number;
    /** The mean time between landings, over the samples with times. 0 when none have one. */
    meanMs: number;
    /** The standard deviation of the time between landings. 0 with fewer than two samples with times. */
    sdMs: number;
}

/**
 * What a set of recent bridge updates says about the operators. Each pair of
 * consecutive updates is one sample: the time between their landings, or a
 * null member when either has no block time. The most recent
 * LAGGING_MAX_SAMPLES samples are the ensemble.
 *
 * @param updates The recent bridge updates, oldest first.
 * @returns The reading.
 */
function operatorReadingOf(updates: BridgeUpdate[]): OperatorReading {
    const samples = updates
        .slice(1)
        .map((update, index) => {
            const previous = updates[index].blockTime;
            return update.blockTime === null || previous === null ? null : (update.blockTime - previous) * 1000;
        })
        .slice(-LAGGING_MAX_SAMPLES);
    const timed = samples.filter((sample) => sample !== null);
    const meanMs = timed.length === 0 ? 0 : timed.reduce((sum, sample) => sum + sample, 0) / timed.length;
    const sdMs =
        timed.length < 2
            ? 0
            : Math.sqrt(timed.reduce((sum, sample) => sum + (sample - meanMs) ** 2, 0) / (timed.length - 1));
    const lastLanded = [...updates].reverse().find((update) => update.blockTime !== null)?.blockTime ?? null;
    const newest = updates.at(-1);
    return {
        cycleSeen: samples.length > 0,
        laggingExists: samples.length >= LAGGING_MIN_SAMPLES,
        newestOutsideHistory: newest !== undefined && newest.blockTime === null,
        newestSignature: newest?.signature,
        dueAtMs: lastLanded === null ? 0 : lastLanded * 1000 + meanMs,
        meanMs,
        sdMs,
    };
}

/**
 * When the next update counts as lagging: LAGGING_DEVIATIONS standard deviations past when it was due.
 *
 * @param reading The reading.
 * @returns The time, in ms since the epoch.
 */
const laggingAtMs = (reading: OperatorReading): number => reading.dueAtMs + LAGGING_DEVIATIONS * reading.sdMs;

/**
 * The data `lagging` carries for a reading: when the next update was due,
 * the usual time between landings, and how far past due it is, counted on
 * one tick that runs only while something subscribes.
 *
 * @param reading The reading.
 * @returns The node's data.
 */
function laggingDataOf(reading: OperatorReading) {
    const offAverageMs$ = timer(0, OFF_AVERAGE_EMITS_EVERY_MS).pipe(
        map(() => Date.now() - reading.dueAtMs),
        share()
    );
    return {
        dueAtMs: reading.dueAtMs,
        meanMs: reading.meanMs,
        sdMs: reading.sdMs,
        offAverageMs$,
        offAverageSd$: offAverageMs$.pipe(map((offAverageMs) => offAverageMs / reading.sdMs)),
    };
}

/**
 * Whether a reading is lagging now: lagging exists, and either the newest
 * update is outside the node's history or the next one is past its lagging
 * time.
 *
 * @param reading The reading.
 * @returns `true` when lagging.
 */
const isLaggingNow = (reading: OperatorReading): boolean =>
    reading.laggingExists && (reading.newestOutsideHistory || Date.now() >= laggingAtMs(reading));

/**
 * Starts the operator machine: whether the bridge's operators are making
 * progress, from the time between the bridge's updates landing. A sample is
 * one complete cycle, from one update landing to the next. The machine is
 * `progressing` once it has seen a cycle. It is `lagging` only once the
 * ensemble has LAGGING_MIN_SAMPLES members, when the next update is
 * LAGGING_DEVIATIONS standard deviations past when it was due (the last
 * landing plus the mean), or when the newest update is outside the node's
 * history. It goes back to `progressing` when an update lands. It reads the
 * recent bridge updates machine it is given, which it neither starts nor
 * stops; that machine needs a bound of at least LAGGING_MAX_SAMPLES + 1
 * updates, and its seed LAGGING_MIN_SAMPLES + 1.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param recentBridgeUpdates The running recent bridge updates machine.
 * @returns The running machine; its owner ends it with `stop()`.
 */
export function createOperatorMachine(
    connections: ChainConnections,
    recentBridgeUpdates: RunningMachineSet<typeof RecentBridgeUpdatesGraph.nodes, typeof RecentBridgeUpdatesGraph.edges>
) {
    const started$ = new ReplaySubject<RunningMachineSet<typeof OperatorGraph.nodes, typeof OperatorGraph.edges>>(1);
    const state$ = currentNode$(started$);

    // The reading of the recent bridge updates, each time they change.
    const reading$: Observable<OperatorReading> = recentBridgeUpdates.state$.pipe(
        filter(isNode('holdingRecentBridgeUpdates')),
        map(({ data }) => operatorReadingOf(data.updates))
    );

    // From `undetermined` or `progressing`: lagging now, or at the reading's lagging time once lagging exists.
    const laggingFrom$ = (node: 'undetermined' | 'progressing') =>
        nodeDataOnEntry$(state$, node).pipe(
            switchMap(() => reading$),
            switchMap((reading) => {
                if (!reading.laggingExists) return NEVER;
                if (isLaggingNow(reading)) return of(reading);
                return timer(laggingAtMs(reading) - Date.now()).pipe(map(() => reading));
            }),
            take(1),
            map(laggingDataOf)
        );

    const machine = OperatorGraph.implement({
        progressing: {
            $: () =>
                nodeDataOnEntry$(state$, 'undetermined').pipe(
                    switchMap(() => reading$),
                    filter((reading) => reading.cycleSeen && !isLaggingNow(reading)),
                    take(1)
                ),
            next: () => ({}),
        },
        laggingThresholdCrossed: {
            $: () => merge(laggingFrom$('undetermined'), laggingFrom$('progressing')),
            next: (data) => data,
        },
        updateLanded: {
            // The newest update changes from the one held when lagging was entered.
            $: () =>
                nodeDataOnEntry$(state$, 'lagging').pipe(
                    switchMap(() =>
                        reading$.pipe(
                            map(({ newestSignature }) => newestSignature),
                            distinctUntilChanged(),
                            skip(1),
                            take(1)
                        )
                    )
                ),
            next: () => ({}),
        },
        rpcDependencyBecameUnavailable: {
            $: () => rpcDependencyBecameUnavailable$(connections, ['solana']),
            next: () => ({ unavailableRpcDependencies$: unavailableRpcDependencies$(connections, ['solana']) }),
        },
    });

    const running = machine
        .close()
        .start('undetermined', undefined, {
            undetermined: { unavailableRpcDependencies$: unavailableRpcDependencies$(connections, ['solana']) },
        });
    started$.next(running);
    return running;
}

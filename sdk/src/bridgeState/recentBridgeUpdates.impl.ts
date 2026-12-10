import { type RunningMachineSet } from '@yaw-rx/ystate';
import { type Address } from '@solana/kit';
import { combineLatest, distinctUntilChanged, filter, map, ReplaySubject, scan, startWith, switchMap, take } from 'rxjs';
import { TOKEN_PROGRAM_ADDRESS } from '../program/programs/token.js';
import {
    bothReady$,
    rpcDependencyBecameUnavailable$,
    unavailableRpcDependencies$,
} from '../proofRequest/connectedRead.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import { type BridgeUpdate, bridgeUpdateOf } from '../rpc/solana/bridgeUpdates.js';
import { type createTransactionLogsMachine } from '../solana/transactionLogs.impl.js';
import { currentNode$ } from '../utils/machines.js';
import { type createPastBridgeUpdatesMachine } from './pastBridgeUpdates.impl.js';
import { RecentBridgeUpdatesGraph } from './recentBridgeUpdates.js';
import { isNode, nodeDataOnEntry$ } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions } from '@yaw-rx/ystate/operators';

/** The running machines the recent bridge updates are read from. */
export interface RecentBridgeUpdatesSources {
    /** The updates that had already landed at the start, from `createPastBridgeUpdatesMachine`. */
    pastBridgeUpdates: ReturnType<typeof createPastBridgeUpdatesMachine>;
    /** The bridge state account's transactions as they land, from `createTransactionLogsMachine`. */
    stateTransactionLogs: ReturnType<typeof createTransactionLogsMachine>;
}

/**
 * Every update in the lists, each once (by its signature), oldest first, the
 * most recent `bound` of them.
 *
 * @param bound How many updates to keep.
 * @param lists The lists of updates.
 * @returns The merged updates.
 */
/** No bridge updates yet: where the updates pulled so far start. */
const noBridgeUpdates: BridgeUpdate[] = [];

const mergedBridgeUpdates = (bound: number, ...lists: BridgeUpdate[][]): BridgeUpdate[] => {
    const bySignature = new Map<string, BridgeUpdate>();
    for (const list of lists) for (const update of list) bySignature.set(update.signature, update);
    return [...bySignature.values()].sort((a, b) => a.slot - b.slot).slice(-bound);
};

/**
 * Starts the recent bridge updates machine: the bridge's most recent
 * updates, from the updates that had already landed at the start and those
 * that land after, each kept once and bounded in number. It reads from
 * running machines it is given, which it neither starts nor stops. It is
 * `undetermined`, keeping what it held, until the past updates are read and
 * again whenever the Solana connection becomes unusable.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param sources The past bridge updates and the state account's transaction logs machines.
 * @param bound How many of the most recent updates to keep.
 * @param programAddress The Nori Solana bridge program address.
 * @returns The running machine; its owner ends it with `stop()`.
 */
export function createRecentBridgeUpdatesMachine(
    connections: ChainConnections,
    sources: RecentBridgeUpdatesSources,
    bound: number,
    programAddress: Address = TOKEN_PROGRAM_ADDRESS
) {
    const started$ = new ReplaySubject<RunningMachineSet<typeof RecentBridgeUpdatesGraph.nodes, typeof RecentBridgeUpdatesGraph.edges>>(1);
    const state$ = currentNode$(started$);

    // Every update the state account's transaction logs have brought since the start, kept while
    // the machine moves between nodes so none that land while it is undetermined are lost.
    const pulledBridgeUpdates$ = sources.stateTransactionLogs.state$.pipe(
        filter(isNode('current')),
        map(({ data }) =>
            data.transactions
                .map((transaction) => bridgeUpdateOf(transaction, programAddress))
                .filter((update) => update !== undefined)
        ),
        scan((pulled, more) => mergedBridgeUpdates(bound, pulled, more), noBridgeUpdates),
        startWith(noBridgeUpdates),
        distinctUntilChanged((a, b) => a.length === b.length && a.at(-1)?.signature === b.at(-1)?.signature),
        heldAcrossTransitions({ replayLatest: true })
    );

    // The updates that had already landed at the start, once read.
    const pastBridgeUpdates$ = sources.pastBridgeUpdates.state$.pipe(
        filter(isNode('current')),
        map(({ data }) => data)
    );

    const machine = RecentBridgeUpdatesGraph.implement({
        pastBridgeUpdatesRead: {
            // Once the Solana connection is usable and the past updates are read.
            $: () =>
                nodeDataOnEntry$(state$, 'undetermined').pipe(
                    switchMap((held) =>
                        bothReady$(connections, ['solana']).pipe(
                            switchMap(() => combineLatest([pastBridgeUpdates$, pulledBridgeUpdates$]).pipe(take(1))),
                            map(([past, pulled]) => ({
                                updates: mergedBridgeUpdates(bound, held.updates, past.updates, pulled),
                                historyEnded: past.historyEnded,
                            }))
                        )
                    )
                ),
            next: (held) => held,
        },
        anotherBridgeUpdateLanded: {
            $: () =>
                nodeDataOnEntry$(state$, 'holdingRecentBridgeUpdates').pipe(
                    switchMap((held) =>
                        pulledBridgeUpdates$.pipe(
                            map((pulled) => mergedBridgeUpdates(bound, held.updates, pulled)),
                            filter((updates) => updates.at(-1)?.signature !== held.updates.at(-1)?.signature),
                            take(1),
                            map((updates) => ({ updates, historyEnded: held.historyEnded }))
                        )
                    )
                ),
            next: (held) => held,
        },
        rpcDependencyBecameUnavailable: {
            $: () => rpcDependencyBecameUnavailable$(connections, ['solana']),
            next: (_unavailable, _dest, held) => ({
                ...held,
                unavailableRpcDependencies$: unavailableRpcDependencies$(connections, ['solana']),
            }),
        },
    });

    const running = machine.close().start('undetermined', undefined, {
        undetermined: {
            updates: [],
            historyEnded: false,
            unavailableRpcDependencies$: unavailableRpcDependencies$(connections, ['solana']),
        },
    });
    started$.next(running);
    return running;
}

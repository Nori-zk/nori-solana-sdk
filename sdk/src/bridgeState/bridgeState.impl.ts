import { type RunningMachineSet } from '@yaw-rx/ystate';
import { combineLatest, distinctUntilChanged, filter, map, merge, ReplaySubject, switchMap, take } from 'rxjs';
import { ETHEREUM_NETWORKS } from '../chains/ethereum.const.js';
import { type BridgeStateGraph as BridgeGraphAccountGraph } from '../proofQueue/bridgeState.js';
import {
    bothReady$,
    rpcDependencyBecameUnavailable$,
    unavailableRpcDependencies$,
} from '../proofRequest/connectedRead.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import { currentNode$ } from '../utils/machines.js';
import { beaconSlotOf } from './beaconSlot.js';
import { BridgeStateGraph, type BridgeStateGraph as BridgeGraphGraph } from './bridgeState.js';
import { type FinalizedBlockGraph } from './finalizedBlock.js';
import { isNode, nodeDataOnEntry$, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions } from '@yaw-rx/ystate/operators';

/** The running machines the bridge state is read from. */
export interface BridgeStateSources {
    /** The bridge program's state account, from `proofQueue`'s `createBridgeStateMachine`. */
    bridgeStateAccount: RunningMachineSet<typeof BridgeGraphAccountGraph.nodes, typeof BridgeGraphAccountGraph.edges>;
    /** Ethereum's latest finalized block, from `createFinalizedBlockMachine`. */
    finalizedBlock: RunningMachineSet<typeof FinalizedBlockGraph.nodes, typeof FinalizedBlockGraph.edges>;
}

/** An Ethereum network's beacon genesis time (unix seconds) and slot time. */
export interface BeaconTiming {
    beaconGenesisTime: number;
    secondsPerSlot: number;
}

/** Solana's `latest_head` and `queue_cursor`. */
interface Head {
    latestHead: bigint;
    queueCursor: bigint;
}

/** Ethereum's finalized block: its number and its beacon slot. */
interface Finalized {
    blockNumber: bigint;
    slot: bigint;
}

/**
 * Starts the bridge state machine: where the bridge is, from the chains
 * alone. It classifies the Solana state account's `latest_head` against
 * Ethereum's finalized slot, both from running machines it is given, which
 * it neither starts nor stops. It is `undetermined` until both hold a value,
 * and again whenever an RPC connection it depends on becomes unusable.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param sources The state account and finalized block machines it reads from.
 * @param ethereumNetwork The Ethereum network's beacon genesis time and slot time.
 * @returns The running machine; its owner ends it with `stop()`.
 */
export function createBridgeStateMachine(
    connections: ChainConnections,
    sources: BridgeStateSources,
    ethereumNetwork: BeaconTiming = ETHEREUM_NETWORKS.sepolia
) {
    const started$ = new ReplaySubject<RunningMachineSet<typeof BridgeGraphGraph.nodes, typeof BridgeGraphGraph.edges>>(1);
    const state$ = currentNode$(started$);

    // Solana's latest_head and queue_cursor, each time the state account's held value changes them.
    const head$ = sources.bridgeStateAccount.state$.pipe(
        filter(isNode('current')),
        map(({ data }) => data.bridgeState),
        filter((bridgeState) => bridgeState !== undefined),
        map(({ latestHead, queueCursor }): Head => ({ latestHead, queueCursor })),
        distinctUntilChanged((a, b) => a.latestHead === b.latestHead && a.queueCursor === b.queueCursor),
        heldAcrossTransitions({ replayLatest: true })
    );

    // Ethereum's finalized block and its slot, each time the held block changes.
    const finalized$ = sources.finalizedBlock.state$.pipe(
        filter(isNode('current')),
        map(
            ({ data }): Finalized => ({
                blockNumber: BigInt(data.blockNumber),
                slot: beaconSlotOf(data.timestamp, ethereumNetwork),
            })
        ),
        distinctUntilChanged((a, b) => a.blockNumber === b.blockNumber),
        heldAcrossTransitions({ replayLatest: true })
    );

    // `undetermined` decides once its RPC connections are usable and both sources hold a value.
    const fromUndetermined$ = runOnceOnEntry$(state$, 'undetermined', () =>
        bothReady$(connections).pipe(switchMap(() => combineLatest([head$, finalized$]).pipe(take(1))))
    );

    // `updateLanded` decides on entry, against the finalized slot held then.
    const fromUpdateLanded$ = runOnceOnEntry$(state$, 'updateLanded', (head) =>
        finalized$.pipe(
            take(1),
            map((finalized): [Head, Finalized] => [head, finalized])
        )
    );

    // `awaitingFinality` waits for a finalized slot past latest_head.
    const finalityArrived$ = nodeDataOnEntry$(state$, 'awaitingFinality').pipe(
        switchMap((head) =>
            finalized$.pipe(
                filter((finalized) => finalized.slot > head.latestHead),
                take(1),
                map((finalized): [Head, Finalized] => [head, finalized])
            )
        )
    );

    // An update landed: latest_head moved away from the one the node holds.
    const updateLanded$ = merge(nodeDataOnEntry$(state$, 'awaitingFinality'), nodeDataOnEntry$(state$, 'awaitingProof')).pipe(
        switchMap((held) =>
            head$.pipe(
                filter((head) => head.latestHead !== held.latestHead),
                take(1)
            )
        )
    );

    const machine = BridgeStateGraph.implement({
        // The finalized slot is not past latest_head.
        caughtUp: {
            $: () =>
                merge(fromUndetermined$, fromUpdateLanded$).pipe(
                    filter(([head, finalized]) => finalized.slot <= head.latestHead)
                ),
            next: ([{ latestHead, queueCursor }]) => ({ latestHead, queueCursor }),
        },
        // The finalized slot is past latest_head: the job runs to the finalized block.
        finalityPastHead: {
            $: () =>
                merge(fromUndetermined$, fromUpdateLanded$, finalityArrived$).pipe(
                    filter(([head, finalized]) => finalized.slot > head.latestHead)
                ),
            next: ([{ latestHead, queueCursor }, finalized]) => ({ latestHead, queueCursor, jobToBlock: finalized.blockNumber }),
        },
        updateLanded: {
            $: () => updateLanded$,
            next: ({ latestHead, queueCursor }) => ({ latestHead, queueCursor }),
        },
        rpcDependencyBecameUnavailable: {
            $: () => rpcDependencyBecameUnavailable$(connections),
            next: () => ({ unavailableRpcDependencies$: unavailableRpcDependencies$(connections) }),
        },
    });

    const running = machine
        .close()
        .start('undetermined', undefined, { undetermined: { unavailableRpcDependencies$: unavailableRpcDependencies$(connections) } });
    started$.next(running);
    return running;
}

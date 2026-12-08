import { combineLatest, distinctUntilChanged, filter, map, merge, ReplaySubject, switchMap, take } from 'rxjs';
import { ETHEREUM_NETWORKS } from '../chains/ethereum.const.js';
import { type NoriSolTokenBridge } from '../program/accounts/noriSolTokenBridge.js';
import { type createBridgeStateMachine as createBridgeStateAccountMachine } from '../proofQueue/bridgeState.impl.js';
import {
    bothReady$,
    rpcDependencyBecameUnavailable$,
    unavailableRpcDependencies$,
} from '../proofRequest/connectedRead.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import {
    atNode,
    dataOnEntry$,
    heldAcrossMoves,
    requestOnEntry$,
    stateOf$,
    type StartedMachine,
    withOutcome,
} from '../utils/machines.js';
import { beaconSlotOf } from './beaconSlot.js';
import { BridgeStateGraph, type BridgeStateState } from './bridgeState.js';
import { type createFinalizedBlockMachine } from './finalizedBlock.impl.js';

/** The running machines the bridge state is read from. */
export interface BridgeStateSources {
    /** The bridge program's state account, from `proofQueue`'s `createBridgeStateMachine`. */
    bridgeStateAccount: ReturnType<typeof createBridgeStateAccountMachine>;
    /** Ethereum's latest finalized block, from `createFinalizedBlockMachine`. */
    finalizedBlock: ReturnType<typeof createFinalizedBlockMachine>;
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
 * Where the bridge is, for a head and a finalized block: `caughtUp` when the
 * finalized slot is not past `latest_head`, `finalityPastHead` when it is.
 *
 * @param head Solana's `latest_head` and `queue_cursor`.
 * @param finalized Ethereum's finalized block and its slot.
 * @returns The outcome, with the data of the node it leads to.
 */
const positionOf = (head: Head, finalized: Finalized) =>
    finalized.slot > head.latestHead
        ? { outcome: 'finalityPastHead' as const, ...head, jobToBlock: finalized.blockNumber }
        : { outcome: 'caughtUp' as const, ...head };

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
    const started$ = new ReplaySubject<StartedMachine<BridgeStateState>>(1);
    const state$ = stateOf$(started$);

    // Solana's latest_head and queue_cursor, each time the state account's held value changes them.
    const head$ = sources.bridgeStateAccount.state$.pipe(
        filter(atNode('current')),
        map(({ data }) => data.bridgeState),
        filter((bridgeState): bridgeState is NoriSolTokenBridge => bridgeState !== undefined),
        map(({ latestHead, queueCursor }): Head => ({ latestHead, queueCursor })),
        distinctUntilChanged((a, b) => a.latestHead === b.latestHead && a.queueCursor === b.queueCursor),
        heldAcrossMoves({ replayLatest: true })
    );

    // Ethereum's finalized block and its slot, each time the held block changes.
    const finalized$ = sources.finalizedBlock.state$.pipe(
        filter(atNode('current')),
        map(
            ({ data }): Finalized => ({
                blockNumber: BigInt(data.blockNumber),
                slot: beaconSlotOf(data.timestamp, ethereumNetwork),
            })
        ),
        distinctUntilChanged((a, b) => a.blockNumber === b.blockNumber),
        heldAcrossMoves({ replayLatest: true })
    );

    // `undetermined` decides once its RPC connections are usable and both sources hold a value.
    const fromUndetermined$ = requestOnEntry$(state$, 'undetermined', () =>
        bothReady$(connections).pipe(
            switchMap(() => combineLatest([head$, finalized$]).pipe(take(1))),
            map(([head, finalized]) => positionOf(head, finalized))
        )
    );

    // `updateLanded` decides on entry, against the finalized slot held then.
    const fromUpdateLanded$ = requestOnEntry$(state$, 'updateLanded', (head) =>
        finalized$.pipe(
            take(1),
            map((finalized) => positionOf(head, finalized))
        )
    );

    // `awaitingFinality` waits for a finalized slot past latest_head.
    const finalityArrived$ = dataOnEntry$(state$, 'awaitingFinality').pipe(
        switchMap((head) =>
            finalized$.pipe(
                filter((finalized) => finalized.slot > head.latestHead),
                take(1),
                map((finalized) => positionOf(head, finalized))
            )
        )
    );

    // An update landed: latest_head moved away from the one the node holds.
    const updateLanded$ = merge(dataOnEntry$(state$, 'awaitingFinality'), dataOnEntry$(state$, 'awaitingProof')).pipe(
        switchMap((held) =>
            head$.pipe(
                filter((head) => head.latestHead !== held.latestHead),
                take(1)
            )
        )
    );

    const machine = BridgeStateGraph.implement({
        caughtUp: {
            $: () => merge(withOutcome(fromUndetermined$, 'caughtUp'), withOutcome(fromUpdateLanded$, 'caughtUp')),
            next: ({ latestHead, queueCursor }) => ({ latestHead, queueCursor }),
        },
        finalityPastHead: {
            $: () =>
                merge(
                    withOutcome(fromUndetermined$, 'finalityPastHead'),
                    withOutcome(fromUpdateLanded$, 'finalityPastHead'),
                    withOutcome(finalityArrived$, 'finalityPastHead')
                ),
            next: ({ latestHead, queueCursor, jobToBlock }) => ({ latestHead, queueCursor, jobToBlock }),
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

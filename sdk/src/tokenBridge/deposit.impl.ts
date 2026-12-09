import { type Address } from '@solana/kit';
import { combineLatest, distinctUntilChanged, filter, map, type Observable, ReplaySubject, switchMap, take } from 'rxjs';
import { type createBridgeStateMachine } from '../bridgeState/bridgeState.impl.js';
import { type BridgeStateState } from '../bridgeState/bridgeState.js';
import { type createFinalizedBlockMachine } from '../bridgeState/finalizedBlock.impl.js';
import { type ProofAvailableProofRequestSnapshot } from '../proofRequest/getProofRequestStateSnapshot.js';
import { createProofRequestOfTransactionMachine } from '../proofRequest/proofRequestOfTransaction.impl.js';
import { createProofRequestWitnessMachine } from '../proofRequest/proofRequestWitness.impl.js';
import { ProofRequestState } from '../proofRequest/types.js';
import { type createCommittedProofQueueBatchesMachine } from '../proofQueue/committedProofQueueBatches.impl.js';
import { bothReady$, rpcDependencyBecameUnavailable$, unavailableRpcDependencies$ } from '../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { type ChainConnections } from '../rpc/connection/connections.js';
import { type ReadRetryBackoff, readMachineValues$ } from '../rpc/connection/operations/readThroughConnections.impl.js';
import { MAX_BATCH_SIZE } from '../rpc/nori/commitTimes.js';
import { type ProofQueueBatchSummary } from '../rpc/solana/proofQueueBatchSummaries.js';
import { currentNode$, type StartedMachine } from '../utils/machines.js';
import { DepositGraph, type DepositState } from './deposit.js';
import { type createMintedSoFarMachine } from './mintedSoFar.impl.js';
import { nodeOnEntry$ } from '@yaw-rx/ystate/selectors';
import { heldAcrossTransitions } from '@yaw-rx/ystate/operators';

/** The machines a token deposit observes, which it neither starts nor stops: the app starts each once. */
export interface DepositSources {
    /** Where the bridge is (`createBridgeStateMachine` of `bridgeState/`): its `queue_cursor`, and the job it is proving. */
    bridgeState: ReturnType<typeof createBridgeStateMachine>;
    /** Ethereum's latest finalized block (`createFinalizedBlockMachine`). */
    finalizedBlock: ReturnType<typeof createFinalizedBlockMachine>;
    /** The committed proof queue batches (`createCommittedProofQueueBatchesMachine`). */
    committedBatches: ReturnType<typeof createCommittedProofQueueBatchesMachine>;
    /** The recipient's minted so far (`createMintedSoFarMachine`). */
    mintedSoFar: ReturnType<typeof createMintedSoFarMachine>;
}

/** A token deposit: its lock transaction on Ethereum, and its recipient on Solana. */
export interface TokenDeposit {
    lockTransactionHash: string;
    recipient: Address;
}

/** The Ethereum contracts a token deposit is read from. */
export interface DepositAddresses {
    /** The `NoriProofRequestQueue` address. */
    proofQueueAddress: string;
}

/** The token deposit's proof request: its id, and the block its lock was mined in. */
type DepositRequest = { requestId: bigint; requestBlockNumber: bigint };

/** Where the bridge is, as the token deposit reads it: its `queue_cursor`, and the job's block while a proof is awaited. */
type BridgeHead = { queueCursor: bigint; jobToBlock: bigint | undefined };

/** The running witness machine that reads the token deposit's witness in its committed batch. */
type WitnessMachine = ReturnType<typeof createProofRequestWitnessMachine>;

/**
 * The token deposit's proof request as proven: the committed batch holding
 * it, its place in that batch, and the bridge's `queue_cursor`, as
 * `proofRequestSnapshots$` builds it.
 *
 * @param request The token deposit's proof request.
 * @param head Where the bridge is.
 * @param batch The committed batch holding the request.
 * @returns The proof available snapshot.
 */
const proofAvailableOf = (
    request: DepositRequest,
    head: BridgeHead,
    batch: ProofQueueBatchSummary
): ProofAvailableProofRequestSnapshot => ({
    state: ProofRequestState.ProofAvailable,
    requestId: request.requestId,
    requestBlockNumber: request.requestBlockNumber,
    queueCursor: head.queueCursor,
    proofQueueBatchIndex: batch.proofQueueBatchIndex,
    proofQueueBatchAddress: batch.proofQueueBatchAddress,
    root: batch.root,
    inputQueueCursor: batch.inputQueueCursor,
    outputQueueCursor: batch.outputQueueCursor,
    outputBlockNumber: batch.outputBlockNumber,
    previousOutputBlockNumber: batch.previousOutputBlockNumber,
    indexInBatch: request.requestId - batch.inputQueueCursor,
});

/**
 * Whether Ethereum has finalized the block the token deposit's lock was
 * mined in.
 *
 * @param request The token deposit's proof request.
 * @param finalizedBlock Ethereum's finalized block.
 * @returns `true` once the lock's block is finalized.
 */
const lockFinalized = (request: DepositRequest, finalizedBlock: bigint): boolean => request.requestBlockNumber <= finalizedBlock;

/**
 * Whether the token deposit is in the job the bridge is proving: the bridge
 * awaits a proof, the lock's block is at or below the job's block, and its
 * request is among the first `MAX_BATCH_SIZE` requests from `queue_cursor`.
 *
 * @param request The token deposit's proof request.
 * @param head Where the bridge is.
 * @returns `true` when the job being proved holds the token deposit.
 */
const inCurrentJob = (request: DepositRequest, head: BridgeHead): boolean => {
    const fromCursor = request.requestId - head.queueCursor;
    return (
        head.jobToBlock !== undefined &&
        request.requestBlockNumber <= head.jobToBlock &&
        fromCursor >= 0n &&
        fromCursor < BigInt(MAX_BATCH_SIZE)
    );
};

/**
 * How many jobs are ahead of the one that will hold the token deposit: one
 * for each `MAX_BATCH_SIZE` requests from `queue_cursor` to its request, and
 * the job being proved, which does not hold it.
 *
 * @param request The token deposit's proof request.
 * @param head Where the bridge is.
 * @returns The jobs ahead.
 */
const jobsAheadOf = (request: DepositRequest, head: BridgeHead): bigint =>
    (request.requestId - head.queueCursor) / BigInt(MAX_BATCH_SIZE) + (head.jobToBlock === undefined ? 0n : 1n);

/**
 * Starts following one token deposit, from its lock transaction on Ethereum
 * to its recipient's mint on Solana (`DepositGraph`), from the chains alone.
 * It observes the bridge state, Ethereum's finalized block, the committed
 * batches and the recipient's minted so far, which it is given and neither
 * starts nor stops. It owns the read of the proof request its lock enqueued
 * and, once a committed batch holds that request, the read of its witness in
 * that batch: the verified witness that its mint takes, whose value, the
 * recipient's `lockedTokens` at the batch's output block, is what the mint
 * is measured against.
 *
 * Each transition reads only the sources it needs and fires when its own
 * condition holds; the graph's edges decide from which nodes it can fire.
 * Out of `undetermined`, the transitions wait until both chains' connections
 * are usable, so a deposit sent there by a lost connection waits for it to
 * come back rather than returning on the values it last read.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines and clocks.
 * @param sources The machines it observes.
 * @param deposit The lock transaction and the recipient.
 * @param addresses The proof request queue address.
 * @param backoff How long a failed read of its own waits before reading again.
 * @param transportSupport Which transports its own reads may go through, and which first (default: any transport in
 *   the configurer's order).
 * @returns The running machine. Its controls and members:
 *   - `proofRequestMachine`: the read of the proof request its lock enqueued.
 *   - `witnessMachine$`: the read of its witness in the committed batch holding its request, started once a
 *     committed batch holds it; its `current` holds the verified witness that `mintCall$` takes.
 *   - `stop()`: stops the machine and the reads it owns.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export function createDepositMachine(
    connections: ChainConnections,
    sources: DepositSources,
    deposit: TokenDeposit,
    addresses: DepositAddresses,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) {
    const { lockTransactionHash, recipient } = deposit;
    const started$ = new ReplaySubject<StartedMachine<DepositState>>(1);
    const state$ = currentNode$(started$);

    const proofRequestMachine = createProofRequestOfTransactionMachine(
        connections,
        addresses.proofQueueAddress,
        lockTransactionHash,
        backoff,
        transportSupport
    );

    // The proof request the lock enqueued: its id and block, once read.
    const request$ = readMachineValues$(proofRequestMachine).pipe(
        map(({ proofRequest }) => proofRequest),
        filter((proofRequest) => proofRequest !== undefined),
        map(({ requestId, blockNumber }): DepositRequest => ({ requestId, requestBlockNumber: BigInt(blockNumber) })),
        distinctUntilChanged((a, b) => a.requestId === b.requestId && a.requestBlockNumber === b.requestBlockNumber),
        heldAcrossTransitions({ replayLatest: true })
    );

    // Ethereum's finalized block, each time it moves.
    const finalizedBlock$ = readMachineValues$(sources.finalizedBlock).pipe(
        map(({ blockNumber }) => BigInt(blockNumber)),
        distinctUntilChanged(),
        heldAcrossTransitions({ replayLatest: true })
    );

    // Where the bridge is: its queue_cursor, and the job's block while it awaits a proof.
    const head$ = sources.bridgeState.state$.pipe(
        filter((state): state is Exclude<BridgeStateState, { node: 'undetermined' }> => state.node !== 'undetermined'),
        map(
            (state): BridgeHead => ({
                queueCursor: state.data.queueCursor,
                jobToBlock: state.node === 'awaitingProof' ? state.data.jobToBlock : undefined,
            })
        ),
        distinctUntilChanged((a, b) => a.queueCursor === b.queueCursor && a.jobToBlock === b.jobToBlock),
        heldAcrossTransitions({ replayLatest: true })
    );

    // The committed batch holding the request, once there is one.
    const batch$ = combineLatest([request$, readMachineValues$(sources.committedBatches)]).pipe(
        map(([{ requestId }, { committed }]): ProofQueueBatchSummary | undefined =>
            committed.find(({ inputQueueCursor, outputQueueCursor }) => inputQueueCursor <= requestId && requestId < outputQueueCursor)
        ),
        distinctUntilChanged((a, b) => a?.proofQueueBatchIndex === b?.proofQueueBatchIndex),
        heldAcrossTransitions({ replayLatest: true })
    );

    // The read of the token deposit's witness in the committed batch holding its request, started once a committed
    // batch first holds it, whichever node the deposit is in: `minted` can be reached from every waiting node. Batches
    // are append-only, so the batch holding the request never changes once there is one.
    const witnessMachine$ = new ReplaySubject<WitnessMachine>(1);
    const witnessStart = combineLatest([request$, head$, batch$])
        .pipe(
            filter(([, , batch]) => batch !== undefined),
            take(1),
            map(([request, head, batch]) =>
                createProofRequestWitnessMachine(
                    connections,
                    addresses.proofQueueAddress,
                    proofAvailableOf(request, head, batch),
                    backoff,
                    transportSupport
                )
            )
        )
        .subscribe(witnessMachine$);

    // Whether the recipient's minted_so_far covers the token deposit's leaf value: the verified witness's value, the
    // recipient's lockedTokens at the batch's output block, once the witness is read.
    const leafCovered$ = combineLatest([
        witnessMachine$.pipe(
            switchMap((machine) => readMachineValues$(machine)),
            map(({ verifiedWitness }) => verifiedWitness),
            filter((verifiedWitness) => verifiedWitness !== undefined),
            map(({ value }) => value.value)
        ),
        readMachineValues$(sources.mintedSoFar),
    ]).pipe(
        map(([leafValue, { minted }]) => (minted ?? 0n) >= leafValue),
        distinctUntilChanged(),
        heldAcrossTransitions({ replayLatest: true })
    );

    /**
     * A transition's condition, followed from each entry into a node. Out of
     * `undetermined`, it is followed only once both chains' connections are
     * usable.
     *
     * @param condition$ What fires the transition, given the state entered.
     * @returns The transition's moves, one per entry.
     */
    const onEntry$ = <T>(condition$: (entered: DepositState) => Observable<T>): Observable<T> =>
        nodeOnEntry$(state$).pipe(
            switchMap((entered) =>
                entered.node === 'undetermined'
                    ? bothReady$(connections).pipe(switchMap(() => condition$(entered)))
                    : condition$(entered)
            ),
            take(1)
        );

    const undetermined = () => ({
        lockTransactionHash,
        recipient,
        unavailableRpcDependencies$: unavailableRpcDependencies$(connections),
    });

    const machine = DepositGraph.implement({
        // Ethereum has not finalized the lock's block, and no committed batch holds its request.
        finalityPending: {
            $: () =>
                onEntry$(() =>
                    combineLatest([request$, finalizedBlock$, batch$]).pipe(
                        filter(([request, finalizedBlock, batch]) => batch === undefined && !lockFinalized(request, finalizedBlock)),
                        map(([{ requestId, requestBlockNumber }]) => ({ requestId, requestBlockNumber }))
                    )
                ),
            next: (data) => data,
        },
        // The lock's block is finalized, no committed batch holds its request, and the job being proved does not hold
        // it. From `waitingForPreviousJobs` it fires again only when the jobs ahead change: once per committed job.
        previousJobsAhead: {
            $: () =>
                onEntry$((entered) =>
                    combineLatest([request$, finalizedBlock$, head$, batch$]).pipe(
                        filter(
                            ([request, finalizedBlock, head, batch]) =>
                                batch === undefined && lockFinalized(request, finalizedBlock) && !inCurrentJob(request, head)
                        ),
                        map(([request, , head]) => ({
                            requestId: request.requestId,
                            requestBlockNumber: request.requestBlockNumber,
                            jobsAhead: jobsAheadOf(request, head),
                        })),
                        filter(({ jobsAhead }) => entered.node !== 'waitingForPreviousJobs' || jobsAhead !== entered.data.jobsAhead)
                    )
                ),
            next: (data) => data,
        },
        // The lock's block is finalized, no committed batch holds its request, and the job being proved holds it.
        inCurrentJob: {
            $: () =>
                onEntry$(() =>
                    combineLatest([request$, finalizedBlock$, head$, batch$]).pipe(
                        filter(
                            ([request, finalizedBlock, head, batch]) =>
                                batch === undefined && lockFinalized(request, finalizedBlock) && inCurrentJob(request, head)
                        ),
                        map(([{ requestId, requestBlockNumber }]) => ({ requestId, requestBlockNumber }))
                    )
                ),
            next: (data) => data,
        },
        // A committed batch holds its request, and the recipient's minted_so_far does not cover its leaf value.
        provedOnSolana: {
            $: () =>
                onEntry$(() =>
                    combineLatest([request$, batch$, leafCovered$]).pipe(
                        filter(([, batch, covered]) => batch !== undefined && !covered),
                        map(([{ requestId }, batch]) => ({ requestId, proofQueueBatchIndex: batch?.proofQueueBatchIndex ?? 0n }))
                    )
                ),
            next: (data) => data,
        },
        // The recipient's minted_so_far covers its leaf value.
        minted: {
            $: () =>
                onEntry$(() =>
                    leafCovered$.pipe(
                        filter((covered) => covered),
                        map(() => ({}))
                    )
                ),
            next: (data) => data,
        },
        rpcDependencyBecameUnavailable: {
            $: () => rpcDependencyBecameUnavailable$(connections),
            next: () => undetermined(),
        },
    });

    const running = machine.close().start('undetermined', undefined, { undetermined: undetermined() });
    started$.next(running);

    // ystate's own stop, kept before `stop` below replaces it on the machine.
    const { stop } = running;
    return Object.assign(running, {
        proofRequestMachine,
        witnessMachine$: witnessMachine$.asObservable(),
        stop: () => {
            stop();
            proofRequestMachine.stop();
            witnessStart.unsubscribe();
            witnessMachine$.pipe(take(1)).subscribe((witness) => witness.stop());
            witnessMachine$.complete();
        },
    });
}

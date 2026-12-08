import { type Address } from '@solana/kit';
import { catchError, EMPTY, filter, finalize, map, merge, NEVER, type Observable, of, switchMap, throwError, timer } from 'rxjs';
import { proofRequestSnapshots$ } from './proofRequestSnapshots.js';
import { type ConnectedReadClients, type ProofRequestConnections } from './connectedRead.js';
import {
    proofRequestStateSnapshot$,
    type ProofRequestStateSnapshot,
    type UndeterminedProofRequestSnapshot,
    type UnprocessedProofRequestSnapshot,
} from './getProofRequestStateSnapshot.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import { ProofRequestTransactionNotMinedError } from '../rpc/eth/errors.js';
import {
    dueOn,
    movedOn,
    type ReadRetryBackoff,
    readMachineMoves$,
    readMachineTransitions,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import {
    DROPPED_AFTER_BLOCKS,
    dropped,
    replaced,
    transactionFollow$,
    transactionFollowOf,
} from '../rpc/eth/transactionFollow.js';
import { atNode, heldAcrossMoves, withOutcome } from '../utils/machines.js';
import { ProofRequestState } from './types.js';
import { ProofRequestStateGraph, type ProofRequestStateNodeUnion } from './proofRequest.js';
import { ProofRequestSnapshotGraph, type ProofRequestSnapshotState } from './proofRequestSnapshot.js';

/** The proof request to follow: the transaction that enqueued it, and where. */
export interface FollowedProofRequest {
    /** The Ethereum `NoriProofRequestQueue` address. */
    proofQueueAddress: string;
    /** The Ethereum transaction that enqueued the proof request. */
    proofRequestTxHash: string;
    /** The Nori Solana bridge program address. */
    programAddress?: Address;
}

/**
 * A followed proof request, as its snapshot read finds it: the transaction
 * that enqueued it, that transaction as last read, and where the request is.
 */
type FollowedSnapshot = Extract<ProofRequestSnapshotState, { node: 'current' }>['data'];

/** The data a proof request machine's node holds. */
type ProofRequestNodeData<TNode extends ProofRequestStateNodeUnion['node']> = Extract<
    ProofRequestStateNodeUnion,
    { node: TNode }
>['data'];

/**
 * Where a snapshot read takes the proof request: the transition it moves on,
 * with the data of the node it leads to.
 */
type Arrival =
    | { outcome: 'valueArrived'; data: ProofRequestNodeData<'current'> }
    | { outcome: 'proven'; data: ProofRequestNodeData<'proofAvailable'> }
    | { outcome: 'transactionReplaced'; data: ProofRequestNodeData<'transactionReplaced'> }
    | { outcome: 'transactionDropped'; data: ProofRequestNodeData<'transactionDropped'> };

const UNDETERMINED: UndeterminedProofRequestSnapshot = { state: ProofRequestState.Undetermined };

/**
 * Starts following one Ethereum proof request until a committed proof queue
 * batch on Solana covers it, reading through both connections. It looks the
 * request up at once, then reads it again every `pollIntervalMs` and on
 * every `recheckTrigger$` emission until its proof is available. While the
 * transaction that enqueued it is not mined, each read follows that
 * transaction, and it ends `transactionReplaced` or `transactionDropped`
 * when the transaction never will be.
 *
 * The reads are a read machine it owns (`ProofRequestSnapshotGraph`), as the
 * clock owns its sample: the proof request moves as its read machine moves,
 * and decides itself where each snapshot read takes it (`arrivalOf`).
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param request The transaction that enqueued the request (its starting data), and the addresses.
 * @param knownSnapshot Where the request is already known to be, to resume
 *   from there (`current`, or `proofAvailable` for a proven one); it is
 *   looked up from the transaction when omitted.
 * @param pollIntervalMs The delay between reads in ms (default: 15000).
 * @param recheckTrigger$ An extra read signal, e.g. bridge state changes from the websocket.
 * @param backoff How long a failed read waits before reading again.
 * @param droppedAfterBlocks Blocks the node may not know the enqueuing transaction before it counts as dropped (default: 12).
 * @param transportSupport Which transports its reads may go through, and which first (default: any transport in
 *   the configurer's order).
 * @returns The running machine; its states carry the snapshot. Its members and controls:
 *   - `readMachine`: the snapshot read machine it owns.
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: closes the read machine, which moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export function createProofRequestStateMachine(
    connections: ProofRequestConnections,
    request: FollowedProofRequest,
    knownSnapshot?: ProofRequestStateSnapshot,
    pollIntervalMs = 15_000,
    recheckTrigger$: Observable<unknown> = EMPTY,
    backoff: ReadRetryBackoff = {},
    droppedAfterBlocks = DROPPED_AFTER_BLOCKS,
    transportSupport: ApiMethodTransportSupport = 'any'
) {
    const { proofQueueAddress, proofRequestTxHash, programAddress } = request;

    /**
     * Looks the request up from the transaction that enqueued it.
     *
     * @param clients The clients to read through.
     * @param txHash The transaction that enqueued it.
     * @returns Its snapshot, or `undetermined` while the transaction is not mined, once.
     */
    const lookUp$ = (clients: ConnectedReadClients, txHash: string): Observable<FollowedSnapshot['snapshot']> =>
        proofRequestStateSnapshot$(clients, { proofQueueAddress, proofRequestTxHash: txHash, programAddress }).pipe(
            catchError((error: unknown) =>
                error instanceof ProofRequestTransactionNotMinedError ? of(UNDETERMINED) : throwError(() => error)
            )
        );

    /**
     * Reads an unprocessed request again from the bridge.
     *
     * @param clients The clients to read through.
     * @param unprocessed The request as last read.
     * @returns Its snapshot, once.
     */
    const readAgain$ = (
        clients: ConnectedReadClients,
        { requestId, requestBlockNumber }: UnprocessedProofRequestSnapshot
    ): Observable<ProofRequestStateSnapshot> =>
        clients
            .solana((rpc) => proofRequestSnapshots$(rpc, [{ requestId, requestBlockNumber }], programAddress))
            .pipe(map(([snapshot]) => snapshot));

    /**
     * Follows the enqueuing transaction, then looks the request up once it is mined.
     *
     * @param clients The clients to read through.
     * @param followed The request as last read.
     * @returns The request as this read finds it, once.
     */
    const determine$ = (clients: ConnectedReadClients, followed: FollowedSnapshot): Observable<FollowedSnapshot> =>
        clients
            .ethereum((provider) => transactionFollow$(provider, followed.transaction))
            .pipe(
                switchMap((transaction) =>
                    transaction.receipt === undefined
                        ? of({ ...followed, transaction, snapshot: UNDETERMINED })
                        : lookUp$(clients, followed.proofRequestTxHash).pipe(
                              map((snapshot) => ({ ...followed, transaction, snapshot }))
                          )
                )
            );

    /**
     * Where a snapshot read takes the proof request: proven once a committed
     * batch covers it; replaced or dropped while its transaction is not mined
     * and never will be; otherwise the snapshot it holds.
     *
     * @param followed The request as the read found it.
     * @returns The transition, and the data of the node it leads to.
     */
    const arrivalOf = ({ proofRequestTxHash: txHash, transaction, snapshot }: FollowedSnapshot): Arrival => {
        if (snapshot.state === ProofRequestState.ProofAvailable) {
            return { outcome: 'proven', data: { proofRequestTxHash: txHash, snapshot } };
        }
        if (snapshot.state === ProofRequestState.Undetermined && replaced(transaction)) {
            return { outcome: 'transactionReplaced', data: { proofRequestTxHash: txHash, transaction } };
        }
        if (snapshot.state === ProofRequestState.Undetermined && dropped(transaction, droppedAfterBlocks)) {
            return { outcome: 'transactionDropped', data: { proofRequestTxHash: txHash, transaction } };
        }
        return { outcome: 'valueArrived', data: { proofRequestTxHash: txHash, transaction, snapshot } };
    };

    // Looking the request up from the transaction that enqueued it: its starting data.
    const lookingUp = {
        proofRequestTxHash,
        transaction: transactionFollowOf(proofRequestTxHash),
        snapshot: UNDETERMINED,
        failedReads: 0,
    };
    // The read machine starts where the proof request does: looking it up, or holding a known snapshot.
    const readStart =
        knownSnapshot === undefined
            ? ({ node: 'loading', data: lookingUp } as const)
            : ({
                  node: 'current',
                  data: { proofRequestTxHash, transaction: transactionFollowOf(proofRequestTxHash), snapshot: knownSnapshot },
              } as const);

    const readMachine = startReadThroughConnectionsMachine(ProofRequestSnapshotGraph, {
        connections,
        read: (clients, followed) =>
            followed.snapshot.state === ProofRequestState.Unprocessed
                ? readAgain$(clients, followed.snapshot).pipe(map((snapshot) => ({ ...followed, snapshot })))
                : determine$(clients, followed),
        // A read that ended the proof request is not read again.
        refreshOn: (followed) =>
            arrivalOf(followed).outcome === 'valueArrived' ? dueOn(merge(timer(pollIntervalMs), recheckTrigger$)) : dueOn(NEVER),
        transportSupport,
        backoff,
        start: readStart,
    });

    // The read machine's moves, kept while the proof request moves on them, and the read machine closed once
    // the proof request stops following it.
    const moves$ = readMachineMoves$(readMachine, readStart).pipe(
        finalize(() => readMachine.close()),
        heldAcrossMoves()
    );
    // Where each snapshot read takes the proof request.
    const arrived$ = moves$.pipe(
        filter((move) => movedOn(move, 'valueArrived')),
        map(({ state }) => state),
        filter(atNode('current')),
        map(({ data }) => arrivalOf(data))
    );

    const implemented = ProofRequestStateGraph.implement({
        ...readMachineTransitions<ProofRequestNodeData<'current'>>(moves$),
        valueArrived: {
            $: () => withOutcome(arrived$, 'valueArrived'),
            next: ({ data }) => data,
        },
        proven: {
            $: () => withOutcome(arrived$, 'proven'),
            next: ({ data }) => data,
        },
        transactionReplaced: {
            $: () => withOutcome(arrived$, 'transactionReplaced'),
            next: ({ data }) => data,
        },
        transactionDropped: {
            $: () => withOutcome(arrived$, 'transactionDropped'),
            next: ({ data }) => data,
        },
    }).close();

    // The transaction that enqueued the request is its starting data. A known
    // snapshot resumes from there instead of looking the request up; a proven one is done.
    const machine =
        knownSnapshot === undefined
            ? implemented.start('loading', undefined, { loading: lookingUp })
            : knownSnapshot.state === ProofRequestState.ProofAvailable
              ? implemented.start('proofAvailable', undefined, {
                    proofAvailable: { proofRequestTxHash, snapshot: knownSnapshot },
                })
              : implemented.start('current', undefined, {
                    current: {
                        proofRequestTxHash,
                        transaction: transactionFollowOf(proofRequestTxHash),
                        snapshot: knownSnapshot,
                    },
                });

    return Object.assign(machine, {
        readMachine,
        retry: () => readMachine.retry(),
        close: () => readMachine.close(),
    });
}

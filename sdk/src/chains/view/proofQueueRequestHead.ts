import { type RunningMachineSet } from '@yaw-rx/ystate';
import { map, Observable, ReplaySubject, share } from 'rxjs';
import { ProofQueueHeadGraph } from '../../proofQueue/proofQueueHead.js';
import { createChainChangesMachine, gapsOf$ } from '../../rpc/connection/chain/chainChanges.impl.js';
import { type ChainConnections } from '../../rpc/connection/connections.js';
import { startReadThroughConnectionsMachine } from '../../rpc/connection/operations/readThroughConnections.impl.js';
import { proofQueueHead$ } from '../../rpc/eth/proofQueueHead.js';
import { type EthereumLog } from '../../rpc/eth/pushes.js';
import { PROOF_REQUESTED_TOPIC } from '../../rpc/eth/topics.js';

/** Thrown when a pushed log is not the next request at the head, so the head is read instead. */
export class ProofQueueRequestHeadPushError extends Error {
    constructor(
        readonly log: EthereumLog,
        readonly head: bigint | undefined
    ) {
        super(`The pushed log in transaction ${log.transactionHash} is not the next request at head ${head}.`);
        this.name = 'ProofQueueRequestHeadPushError';
    }
}

/**
 * The request head after a pushed log of the queue's requests. A new request at the head moves the head on by one,
 * and a request at the top that a reorg removed moves it back by one. Any other log throws, so a refresh is due and
 * the head is read.
 *
 * @param log The pushed log.
 * @param head The request head before the log.
 * @returns The request head after the log.
 * @throws `ProofQueueRequestHeadPushError` when the log is not the next request at the head, nor the top one removed.
 */
function pushedProofQueueRequestHead(log: EthereumLog, head: bigint | undefined): bigint {
    // The request id is the log's first indexed topic, after the event's own.
    const requestIdTopic = log.topics[1];
    if (head === undefined || requestIdTopic === undefined) throw new ProofQueueRequestHeadPushError(log, head);
    const requestId = BigInt(requestIdTopic);
    if (!log.removed && requestId === head) return requestId + 1n;
    if (log.removed && requestId + 1n === head) return requestId;
    throw new ProofQueueRequestHeadPushError(log, head);
}

/**
 * The stream of the proof queue's request head machine, by connections object. An entry goes when its connections
 * object is garbage-collected.
 */
const proofQueueRequestHeads = new WeakMap<
    ChainConnections,
    Observable<RunningMachineSet<typeof ProofQueueHeadGraph.nodes, typeof ProofQueueHeadGraph.edges>>
>();

/**
 * The running machine that keeps the proof queue's request head on Ethereum, the id the next request gets, given to
 * every subscriber of one connections object. Each log of the queue's requests that its subscription pushes is the
 * head, with no read. The head is read only for what the pushes missed: at the start, after a gap in the
 * subscription, and on each change found while it polls. The first subscriber creates and starts it, every later
 * subscriber is given the same machine, and when the last subscriber unsubscribes the machine is stopped; the next
 * subscriber then creates it again.
 *
 * @param connections The connections object, which identifies the machine: each one has its own.
 * @param proofQueueAddress The `NoriProofRequestQueue` address the machine reads. It is used only when the stream is
 *   first made for the connections object; a later call for the same connections object is given that stream.
 * @returns The running machine, given to each subscriber while anything is subscribed.
 */
export function proofQueueRequestHead$(
    connections: ChainConnections,
    proofQueueAddress: string
): Observable<RunningMachineSet<typeof ProofQueueHeadGraph.nodes, typeof ProofQueueHeadGraph.edges>> {
    let proofQueueRequestHeadMachine$ = proofQueueRequestHeads.get(connections);
    if (proofQueueRequestHeadMachine$ === undefined) {
        proofQueueRequestHeadMachine$ = new Observable<
            RunningMachineSet<typeof ProofQueueHeadGraph.nodes, typeof ProofQueueHeadGraph.edges>
        >((subscriber) => {
            const proofRequested = createChainChangesMachine(connections.ethereum, {
                address: proofQueueAddress,
                topics: [PROOF_REQUESTED_TOPIC],
            });
            const machine = startReadThroughConnectionsMachine(ProofQueueHeadGraph, {
                connections,
                read: (clients) =>
                    clients
                        .ethereum((provider) => proofQueueHead$(provider, proofQueueAddress))
                        .pipe(map((head) => ({ head }))),
                pushedBy: {
                    pushes: () => proofRequested.pushes$,
                    value: (log, { head }) => ({ head: pushedProofQueueRequestHead(log, head) }),
                },
                refreshOn: () => gapsOf$(proofRequested),
                needs: ['ethereum'],
                owns: [proofRequested],
            });
            subscriber.next(machine);
            return () => machine.stop();
        }).pipe(share({ connector: () => new ReplaySubject(1), resetOnRefCountZero: true }));
        proofQueueRequestHeads.set(connections, proofQueueRequestHeadMachine$);
    }
    return proofQueueRequestHeadMachine$;
}

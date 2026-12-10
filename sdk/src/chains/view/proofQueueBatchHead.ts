import { type Address } from '@solana/kit';
import { type RunningMachineSet } from '@yaw-rx/ystate';
import { Observable, ReplaySubject, share } from 'rxjs';
import { BridgeStateGraph } from '../../proofQueue/bridgeState.js';
import { createBridgeStateMachine } from '../../proofQueue/bridgeState.impl.js';
import { type ChainConnections } from '../../rpc/connection/connections.js';

/**
 * The stream of the bridge state machine, by connections object. An entry goes when its connections object is
 * garbage-collected.
 */
const proofQueueBatchHeads = new WeakMap<
    ChainConnections,
    Observable<RunningMachineSet<typeof BridgeStateGraph.nodes, typeof BridgeStateGraph.edges>>
>();

/**
 * The running machine that reads the bridge's state account on Solana, which holds the proof queue's batch head
 * (`proofQueueBatchCount`, the index the next batch gets) and `queueCursor`, given to every subscriber of one
 * connections object. The first subscriber creates and starts it, every later subscriber is given the same machine,
 * and when the last subscriber unsubscribes the machine is stopped; the next subscriber then creates it again.
 *
 * @param connections The connections object, which identifies the machine: each one has its own.
 * @param programAddress The Nori Solana bridge program address the machine reads. It is used only when the stream is
 *   first made for the connections object; a later call for the same connections object is given that stream.
 * @returns The running machine, given to each subscriber while anything is subscribed.
 */
export function proofQueueBatchHead$(
    connections: ChainConnections,
    programAddress: Address
): Observable<RunningMachineSet<typeof BridgeStateGraph.nodes, typeof BridgeStateGraph.edges>> {
    let proofQueueBatchHeadMachine$ = proofQueueBatchHeads.get(connections);
    if (proofQueueBatchHeadMachine$ === undefined) {
        proofQueueBatchHeadMachine$ = new Observable<
            RunningMachineSet<typeof BridgeStateGraph.nodes, typeof BridgeStateGraph.edges>
        >((subscriber) => {
            const machine = createBridgeStateMachine(connections, programAddress);
            subscriber.next(machine);
            return () => machine.stop();
        }).pipe(share({ connector: () => new ReplaySubject(1), resetOnRefCountZero: true }));
        proofQueueBatchHeads.set(connections, proofQueueBatchHeadMachine$);
    }
    return proofQueueBatchHeadMachine$;
}

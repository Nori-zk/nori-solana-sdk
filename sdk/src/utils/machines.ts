import { type MachineStatus, type RunningMachine, type RunningNamespace } from '@yaw-rx/ystate';
import { filter, type Observable, type ObservedValueOf, switchMap, take } from 'rxjs';

/** A graph state, as a running machine's `state$` emits it: one of its nodes and that node's data. */
export type GraphState = ObservedValueOf<RunningMachine['state$']>;

/**
 * An interface's shape as a graph node's data: the same fields as a type
 * alias, which has the implicit index signature node data needs and an
 * interface lacks.
 */
export type AsNodeData<T> = { [K in keyof T]: T[K] };

/**
 * A contract struct's named fields as a graph node's data: ethers decodes a
 * struct as an array that also carries its fields by name, and a node's data
 * widens an array to its elements, losing the names.
 */
export type StructFields<T> = { [K in keyof T as K extends keyof unknown[] | `${number}` ? never : K]: T[K] };

/** A started machine, as far as its states go: a running namespace's `state$`. */
export type StartedMachine<TState extends GraphState> = Pick<RunningNamespace<TState>, 'state$'>;

/**
 * The node the machine is at, with its data, once it has started, and then
 * each node after that.
 *
 * A machine's `$` are written before the machine is started, and ystate
 * subscribes the starting node's `$` inside `.start()`, before `.start()`
 * returns the running machine. Passing the running machine through a
 * `ReplaySubject` lets a `$` wait for it, during `.start()` or after.
 *
 * @param started$ Emits the running machine once `.start()` returns it.
 * @returns The node the machine is at, then each node after that.
 */
export function currentNode$<TState extends GraphState>(
    started$: Observable<StartedMachine<TState>>
): Observable<TState> {
    return started$.pipe(
        take(1),
        switchMap((machine) => machine.state$)
    );
}

/**
 * Emits once when the machine is stopped.
 *
 * @param machine The running machine.
 * @returns The machine's `stopped` status, once.
 */
export function machineStopped(machine: { status$: Observable<MachineStatus> }): Observable<MachineStatus> {
    return machine.status$.pipe(
        filter((status) => status === 'stopped'),
        take(1)
    );
}

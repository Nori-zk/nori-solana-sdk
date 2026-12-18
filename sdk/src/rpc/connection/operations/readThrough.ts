import { type RunningMachineSet } from '@yaw-rx/ystate';
import { type Observable } from 'rxjs';
import { type ConnectedReadClients } from '../../../proofRequest/connectedRead.js';
import { type ChainConnections } from '../connections.js';

/** The identity's type, set by its sentinel: 0n gives bigint, 0 gives number. */
export type Identity<TIdentityType extends 0n | 0> = TIdentityType extends 0n ? bigint : number;

/** A half-open range of identities: `from` is included and `to` is not. */
export interface IdentityRange<TIdentityType extends 0n | 0> {
    /** The first identity in the range. */
    from: Identity<TIdentityType>;
    /** The identity after the last one in the range. */
    to: Identity<TIdentityType>;
}

/**
 * What the author's `latest` closure hands back. The closure makes its tool, such as a chain changes machine, and
 * turns each side of the tool's split (`pushed$` and `polled$`, each its own type) into the record type. The
 * read-through stops the tools in `owns` before itself.
 */
export interface Latest<TRecord> {
    /** The latest records, each already the record type. */
    latest$: Observable<TRecord>;
    /** The machines the closure made. */
    owns: RunningMachineSet[];
}

/**
 * A source read back by range. Its identities are dense, so a skipped identity is a gap, which the read-through
 * reads with `read`. `read` and `latest` both give the record type, so the author turns whatever its call and its
 * tool give into one record.
 */
export interface ListDefinition<TRecord, TIdentityType extends 0n | 0 = 0n> {
    kind: 'list';
    /** The sentinel that sets the identity's type: 0n by default, or 0 for number identities. */
    identityType?: TIdentityType;
    /** A record's identity. */
    identity: (record: TRecord) => Identity<TIdentityType>;
    /** Reads exactly the records in a range: the start, or a gap. */
    read: (clients: ConnectedReadClients, range: IdentityRange<TIdentityType>) => Observable<readonly TRecord[]>;
    /** The latest records, from the tool that fits the source. */
    latest: (connections: ChainConnections) => Latest<TRecord>;
}

/** A source whose latest is the whole value. `read` and `latest` both give the value type. */
export interface ValueDefinition<TValue> {
    kind: 'value';
    /** Reads the value as it is now. */
    read: (clients: ConnectedReadClients) => Observable<TValue>;
    /** The latest value, from the tool that fits the source. */
    latest: (connections: ChainConnections) => Latest<TValue>;
}

/** A source with nothing to read back, such as Nori's websocket of decisions. Its gaps stay. */
export interface StreamDefinition<TRecord> {
    kind: 'stream';
    /** The latest records, from the tool that fits the source. */
    latest: (connections: ChainConnections) => Latest<TRecord>;
}

/** What the source's author provides, by kind. */
export type ReadDefinition<TRecord, TIdentityType extends 0n | 0 = 0n> =
    | ListDefinition<TRecord, TIdentityType>
    | ValueDefinition<TRecord>
    | StreamDefinition<TRecord>;

/** What a read-through gives, by its definition's kind: segments of records, the value, or each record. */
export type ReadThroughOutput<TDefinition> =
    TDefinition extends ListDefinition<infer TRecord, infer _TIdentityType extends 0n | 0>
        ? readonly TRecord[]
        : TDefinition extends ValueDefinition<infer TValue>
          ? TValue
          : TDefinition extends StreamDefinition<infer TRecord>
            ? TRecord
            : never;

/** A running read-through: what it gives, and a stop() that stops what the definition's closure made, then itself. */
export interface ReadThrough<TOutput> {
    /** What the read-through gives, by its definition's kind. */
    output$: Observable<TOutput>;
    /** Stops the machines the definition's closure made, then the read-through. */
    stop: () => void;
}

/**
 * Starts a read-through of a list: the records in `start`, then each record as it arrives, with any gap before it
 * read first, so each segment it gives is in identity order.
 *
 * @param definition The list's definition.
 * @param connections The two chains, with their running connectivity machines.
 * @param start The range read first.
 * @returns The running read-through.
 */
export function startReadThrough<TRecord, TIdentityType extends 0n | 0>(
    definition: ListDefinition<TRecord, TIdentityType>,
    connections: ChainConnections,
    start: IdentityRange<TIdentityType>
): ReadThrough<readonly TRecord[]>;
/**
 * Starts a read-through of a value: the value read, then each latest value.
 *
 * @param definition The value's definition.
 * @param connections The two chains, with their running connectivity machines.
 * @returns The running read-through.
 */
export function startReadThrough<TValue>(definition: ValueDefinition<TValue>, connections: ChainConnections): ReadThrough<TValue>;
/**
 * Starts a read-through of a stream: each latest record.
 *
 * @param definition The stream's definition.
 * @param connections The two chains, with their running connectivity machines.
 * @returns The running read-through.
 */
export function startReadThrough<TRecord>(definition: StreamDefinition<TRecord>, connections: ChainConnections): ReadThrough<TRecord>;
export function startReadThrough<TRecord, TIdentityType extends 0n | 0, TDefinition extends ReadDefinition<TRecord, TIdentityType>>(
    _definition: TDefinition,
    _connections: ChainConnections,
    _start?: IdentityRange<TIdentityType>
): ReadThrough<ReadThroughOutput<TDefinition>> {
    throw new Error('startReadThrough is not implemented.');
}

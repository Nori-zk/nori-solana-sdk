import { define, type RunningMachineSet } from '@yaw-rx/ystate';
import {
    concat,
    delayWhen,
    defer,
    filter,
    finalize,
    map,
    merge,
    mergeMap,
    mergeScan,
    NEVER,
    type Observable,
    of,
    ReplaySubject,
    share,
    Subject,
    take,
    takeUntil,
} from 'rxjs';
import { streamHas } from '../../../utils/streams.js';
import { isBigInt, isNumber } from '../../../utils/validation/index.js';
import { type ApiMethodTransportSupport, type RequestTransport } from '../apiMethodTransportSupport2.js';
import { type Connections, type Connector, type ConnectorWithReads } from '../connections2.js';
import { readThroughConnectionsOf } from './readThroughConnections2.js';
import { dueOn, startReadThroughConnectionsMachine } from './readThroughConnections.impl2.js';

/**
 * A half-open range of identities: `from` is included and `to` is not.
 *
 * @template TIdentity The identity's type, inferred from the definition's sentinel.
 */
export interface IdentityRange<TIdentity> {
    /** The first identity in the range. */
    from: TIdentity;
    /** The identity after the last one in the range. */
    to: TIdentity;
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
 * Where a read-through's reads go: one connector of the app's connections, which the reads wait on while it cannot
 * serve them, the kind of request they are, and the API method's transport support.
 *
 * @template TConnectors Every connector the app has, by its name.
 * @template TRequestKind The kinds of request the connector's reads have.
 * @template TClients The client a read of each kind is given.
 * @template TTransport The transports the connector was configured with.
 * @template TKind The kind of request the reads are.
 */
export interface ReadThroughSource<
    TConnectors extends Record<keyof TConnectors, Connector>,
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
> {
    /** The connector, from the app's connections. */
    connector: (connections: Connections<TConnectors>) => ConnectorWithReads<TRequestKind, TClients, TTransport>;
    /** The connector's name in the connections: what a read waits on while it cannot serve it. */
    name: string;
    /** The kind of request the reads are. */
    kind: TKind;
    /** Which transports the reads may go through, and which first. */
    support: ApiMethodTransportSupport<TRequestKind, TTransport>;
}

/**
 * A source read back by range. Its identities are dense, so a skipped identity is a gap, which the read-through
 * reads with `read`. `read` and `latest` both give the record type, so the author turns whatever its call and its
 * tool give into one record.
 *
 * @template TIdentity The identity's type, inferred from the sentinel: `0n` gives bigint identities, `0` number ones.
 */
export interface ListDefinition<
    TConnectors extends Record<keyof TConnectors, Connector>,
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TRecord,
    TIdentity,
> {
    kind: 'list';
    /** The sentinel the identity's type is inferred from: `0n` for bigint identities, `0` for number ones. */
    identityType: TIdentity;
    /** A record's identity. */
    identity: (record: TRecord) => TIdentity;
    /** Where its reads go. */
    source: ReadThroughSource<TConnectors, TRequestKind, TClients, TTransport, TKind>;
    /** Reads exactly the records in a range, given the kind's client: the start, or a gap. */
    read: (client: TClients[TKind], range: IdentityRange<TIdentity>) => Observable<readonly TRecord[]>;
    /** The latest records, from the tool that fits the source. */
    latest: (connections: Connections<TConnectors>) => Latest<TRecord>;
}

/** A source whose latest is the whole value. `read` and `latest` both give the value type. */
export interface ValueDefinition<
    TConnectors extends Record<keyof TConnectors, Connector>,
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TValue,
> {
    kind: 'value';
    /** Where its read goes. */
    source: ReadThroughSource<TConnectors, TRequestKind, TClients, TTransport, TKind>;
    /** Reads the value as it is now, given the kind's client. */
    read: (client: TClients[TKind]) => Observable<TValue>;
    /** The latest value, from the tool that fits the source. */
    latest: (connections: Connections<TConnectors>) => Latest<TValue>;
}

/** What the source's author provides, by kind. */
export type ReadDefinition<
    TConnectors extends Record<keyof TConnectors, Connector>,
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TRecord,
    TIdentity,
> =
    | ListDefinition<TConnectors, TRequestKind, TClients, TTransport, TKind, TRecord, TIdentity>
    | ValueDefinition<TConnectors, TRequestKind, TClients, TTransport, TKind, TRecord>;

/** What a read-through gives, by its definition's kind: segments of records, or the value. A stream is a value. */
export type ReadThroughOutput<TDefinition> =
    TDefinition extends ListDefinition<
        infer _TConnectors,
        infer _TRequestKind,
        infer _TClients,
        infer _TTransport,
        infer _TKind,
        infer TRecord,
        infer _TIdentity
    >
        ? readonly TRecord[]
        : TDefinition extends ValueDefinition<infer _TConnectors, infer _TRequestKind, infer _TClients, infer _TTransport, infer _TKind, infer TValue>
          ? TValue
          : never;

/** A running read-through: what it gives, and a stop() that stops what the definition's closure made, then itself. */
export interface ReadThrough<TOutput> {
    /** What the read-through gives, by its definition's kind. */
    output$: Observable<TOutput>;
    /** Stops the machines the definition's closure made, then the read-through. */
    stop: () => void;
}

/** A list read-through's carried bound, the identity it expects next, and the segment the last step gave. */
interface ListStep<TRecord, TIdentity> {
    next: TIdentity;
    segment: readonly TRecord[];
}

/**
 * The bigint identity after another.
 *
 * @param identity The identity.
 * @returns The one after it.
 */
const bigintAfter = (identity: bigint): bigint => identity + 1n;

/**
 * The number identity after another.
 *
 * @param identity The identity.
 * @returns The one after it.
 */
const numberAfter = (identity: number): number => identity + 1;

/**
 * Starts a read-through of a list: the records in `start`, then each record as it arrives, with any gap before it
 * read first, so the segments it gives are in identity order. Its identities are the type its sentinel gives. It keeps
 * no records. Its holder places each segment with one splice at `identity(segment[0]) - first`, and an arrival at an
 * identity it already holds replaces the record there with the same splice.
 *
 * @param definition The list's definition.
 * @param connections The app's connections, with their running connectivity machines.
 * @param start The range read first.
 * @returns The running read-through.
 */
export function startReadThrough<
    TConnectors extends Record<keyof TConnectors, Connector>,
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TRecord,
    TIdentity,
>(
    definition: ListDefinition<TConnectors, TRequestKind, TClients, TTransport, TKind, TRecord, TIdentity>,
    connections: Connections<TConnectors>,
    start: IdentityRange<TIdentity>
): ReadThrough<readonly TRecord[]>;
/**
 * Starts a read-through of a value: the value read, then each latest value.
 *
 * @param definition The value's definition.
 * @param connections The app's connections, with their running connectivity machines.
 * @returns The running read-through.
 */
export function startReadThrough<
    TConnectors extends Record<keyof TConnectors, Connector>,
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TValue,
>(
    definition: ValueDefinition<TConnectors, TRequestKind, TClients, TTransport, TKind, TValue>,
    connections: Connections<TConnectors>
): ReadThrough<TValue>;
export function startReadThrough<
    TConnectors extends Record<keyof TConnectors, Connector>,
    TRequestKind extends string,
    TClients extends Record<TRequestKind, object>,
    TTransport extends RequestTransport,
    TKind extends TRequestKind,
    TRecord,
    TIdentity,
>(
    definition: ReadDefinition<TConnectors, TRequestKind, TClients, TTransport, TKind, TRecord, TIdentity>,
    connections: Connections<TConnectors>,
    start?: IdentityRange<TIdentity>
): ReadThrough<readonly TRecord[]> | ReadThrough<TRecord> {
    // Owned by this read-through: made by the author's closure, stopped by its stop().
    const { latest$, owns } = definition.latest(connections);
    const { source } = definition;
    const connector = source.connector(connections);
    // Stops the reads in flight, after the definition's tools.
    const stopped$ = new Subject<void>();
    const stop = (): void => {
        for (const owned of owns) owned.stop();
        stopped$.next();
    };

    // One read, through the read machinery: a read-through machine of its own, which waits for the connector, fails
    // and retries, and stops once the read lands. Shared, so it is read once however many follow it.
    const read$ = <T>(read: (client: TClients[TKind]) => Observable<T>): Observable<T> => {
        const noValues: readonly T[] = [];
        const ReadGraph = define(readThroughConnectionsOf({ values: noValues }));
        return defer(() => {
            const reading = startReadThroughConnectionsMachine(ReadGraph, {
                connector,
                name: source.name,
                kind: source.kind,
                support: source.support,
                read: (client) => read(client).pipe(map((value) => ({ values: [value] }))),
                // A read is read once.
                refreshOn: () => dueOn(NEVER),
            });
            return reading.read$.pipe(
                filter(streamHas('outcome', 'succeeded')),
                take(1),
                mergeMap(({ value }) => value.values),
                finalize(() => reading.stop())
            );
        }).pipe(share({ connector: () => new ReplaySubject<T>(1), resetOnRefCountZero: false }));
    };

    // ------------------------------------------------ value ------------------------------------------------
    if (definition.kind === 'value') {
        // The latest is the whole value, so there is no gap to read. What arrives during the read waits for it.
        const valueRead$ = read$((client) => definition.read(client));
        return {
            output$: merge(valueRead$, latest$.pipe(delayWhen(() => valueRead$))).pipe(takeUntil(stopped$)),
            stop,
        };
    }

    // ------------------------------------------------ list -------------------------------------------------
    // The segments of a list: the start, then each arrival with any gap before it. `next`, the identity expected
    // next, is the carried bound: a gap is told by it and the incoming alone, with one comparison. A gap is read
    // before its arrival and goes out as its own segment, exactly as it was read, then the arrival as its own: each
    // segment in identity order, nothing copied, and each placed by its holder with one splice. What arrives during
    // the start read waits, in order, until it lands.
    const segments$ = (
        list: ListDefinition<TConnectors, TRequestKind, TClients, TTransport, TKind, TRecord, TIdentity>,
        first: IdentityRange<TIdentity>,
        identityAfter: (identity: TIdentity) => TIdentity
    ): Observable<readonly TRecord[]> => {
        const startRead$ = read$((client) => list.read(client, first));
        const noRecords: readonly TRecord[] = [];
        const arrived$ = latest$.pipe(
            delayWhen(() => startRead$),
            mergeScan(
                ({ next }: ListStep<TRecord, TIdentity>, record: TRecord): Observable<ListStep<TRecord, TIdentity>> => {
                    const arrived = list.identity(record);
                    const nextAfter = arrived >= next ? identityAfter(arrived) : next;
                    const arrival: ListStep<TRecord, TIdentity> = { next: nextAfter, segment: [record] };
                    return arrived > next
                        ? concat(
                              read$((client) => list.read(client, { from: next, to: arrived })).pipe(
                                  map((gap): ListStep<TRecord, TIdentity> => ({ next: nextAfter, segment: gap }))
                              ),
                              of(arrival)
                          )
                        : of(arrival);
                },
                { next: first.to, segment: noRecords },
                1
            ),
            map(({ segment }) => segment)
        );
        return merge(startRead$, arrived$).pipe(takeUntil(stopped$));
    };

    if (start === undefined) throw new RangeError('A list read-through starts from a range.');
    // The branch runs once, up front, off the sentinel, so number identities never go through bigint arithmetic. Each
    // identity is guarded as it arrives, and the one after it goes back into the definition's identity type.
    if (isNumber(definition.identityType)) {
        const identityAfter = (identity: TIdentity): TIdentity => {
            if (!isNumber(identity))
                throw new TypeError('A list read-through whose sentinel is a number has number identities.');
            // A cast over the generic: the guard narrowed the identity to a number, and the number after it is the
            // definition's identity type, which arithmetic on a narrowed generic cannot give back.
            return numberAfter(identity) as TIdentity;
        };
        return { output$: segments$(definition, start, identityAfter), stop };
    }
    if (isBigInt(definition.identityType)) {
        const identityAfter = (identity: TIdentity): TIdentity => {
            if (!isBigInt(identity))
                throw new TypeError('A list read-through whose sentinel is a bigint has bigint identities.');
            // A cast over the generic: the guard narrowed the identity to a bigint, and the bigint after it is the
            // definition's identity type, which arithmetic on a narrowed generic cannot give back.
            return bigintAfter(identity) as TIdentity;
        };
        return { output$: segments$(definition, start, identityAfter), stop };
    }
    throw new Error('A list read-through of identities that are neither bigint nor number is not implemented yet.');
}

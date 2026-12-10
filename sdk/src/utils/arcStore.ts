import { Observable, type Subscriber } from 'rxjs';

/** A value a query property can take, compared by equality. */
export type ArcStoreQueryValue = string | bigint | number;

/**
 * How an ARC store identifies, keys and queries its values. The value, identity and query types of the store come
 * from the schema, so a store is made with no type arguments at the call.
 */
export interface ArcStoreSchema<TValue, TIdentity, TQueries extends Record<string, ArcStoreQueryValue>> {
    /** The full identity of a value: for a request, its requestId and the transaction that enqueued it. */
    identityOf: (value: TValue) => TIdentity;
    /** The identity's key in the identity index: equal identities, equal keys. */
    keyOf: (identity: TIdentity) => string;
    /** Each query property and how a value yields it. */
    queries: { [TQuery in keyof TQueries]: (value: TValue) => TQueries[TQuery] };
}

/**
 * An automatically reference-counted rx store. Its entries are held by subscriptions to `select` and `watch`, and an
 * entry is released when the last subscription holding it leaves. The store does not read: whoever reads from the
 * chain puts what it read, and the store shares, identifies, counts and releases.
 */
export interface ArcStore<TValue, TIdentity, TQueries extends Record<string, ArcStoreQueryValue>> {
    /** Every entry whose `query` equals `value`, as that set changes. The subscription holds them. */
    select<TQuery extends keyof TQueries>(query: TQuery, value: TQueries[TQuery]): Observable<readonly TValue[]>;
    /** One entry by its full identity, replayed to each subscriber. The subscription holds it. */
    watch(identity: TIdentity): Observable<TValue>;
    /** Emits once when the chain no longer has this identity: what a follower's requestDroppedByReorg edge reads. */
    dropped(identity: TIdentity): Observable<void>;
    /** Values read or pushed from the chain, put by identity. A value nothing holds is not kept. */
    put(values: readonly TValue[]): void;
    /** An identity the chain no longer has: a log pushed with removed set, or a different hash at its id. */
    drop(identity: TIdentity): void;
    /** Ends the store with its layer: completes every entry's stream for anyone still subscribed. */
    end(): void;
}

/** What one subscription holds: an identity key by `watch`, or a query value by `select`. */
type Holding<TQueries extends Record<string, ArcStoreQueryValue>> =
    | { heldBy: 'watch'; key: string }
    | { heldBy: 'select'; query: keyof TQueries; value: TQueries[keyof TQueries] };

/**
 * Makes an ARC store over a schema. Every lookup goes through one of its indices, by key, never a scan:
 *
 * - identity key to entry: the entry's value;
 * - query, then value, to identity keys: the nested query index;
 * - holder to what it holds, with the subscribers of each identity key and of each query value.
 *
 * An identity names one value, so putting an identity the store already holds changes nothing.
 *
 * @param schema How the store identifies, keys and queries its values.
 * @returns The store.
 */
export function createArcStore<TValue, TIdentity, TQueries extends Record<string, ArcStoreQueryValue>>(
    schema: ArcStoreSchema<TValue, TIdentity, TQueries>
): ArcStore<TValue, TIdentity, TQueries> {
    const queryNames: (keyof TQueries)[] = [];
    for (const query in schema.queries) queryNames.push(query);

    /** Identity key to the value held under it. */
    const entries = new Map<string, TValue>();
    /** Query, then query value, to the identity keys of the entries with that value. */
    const queryIndex = new Map<keyof TQueries, Map<TQueries[keyof TQueries], Set<string>>>();
    /** Holder to what it holds. */
    const holdings = new Map<number, Holding<TQueries>>();
    /** Identity key to the subscribers holding it by `watch`, by holder. */
    const watchers = new Map<string, Map<number, Subscriber<TValue>>>();
    /** Query, then query value, to the subscribers holding it by `select`, by holder. */
    const selectors = new Map<keyof TQueries, Map<TQueries[keyof TQueries], Map<number, Subscriber<readonly TValue[]>>>>();
    /** Identity key to the subscribers waiting for it to be dropped. */
    const droppedWatchers = new Map<string, Set<Subscriber<void>>>();

    let nextHolder = 0;

    const keysWith = (query: keyof TQueries, value: TQueries[keyof TQueries]): Set<string> | undefined =>
        queryIndex.get(query)?.get(value);

    const entriesWith = (query: keyof TQueries, value: TQueries[keyof TQueries]): readonly TValue[] => {
        const values: TValue[] = [];
        for (const key of keysWith(query, value) ?? []) {
            const entry = entries.get(key);
            if (entry !== undefined) values.push(entry);
        }
        return values;
    };

    const isHeld = (key: string, value: TValue): boolean =>
        (watchers.get(key)?.size ?? 0) > 0 ||
        queryNames.some((query) => (selectors.get(query)?.get(schema.queries[query](value))?.size ?? 0) > 0);

    const notifySelectors = (value: TValue): void => {
        for (const query of queryNames) {
            const queryValue = schema.queries[query](value);
            const subscribers = selectors.get(query)?.get(queryValue);
            if (subscribers === undefined) continue;
            const values = entriesWith(query, queryValue);
            for (const subscriber of subscribers.values()) subscriber.next(values);
        }
    };

    const addEntry = (key: string, value: TValue): void => {
        entries.set(key, value);
        for (const query of queryNames) {
            const queryValue = schema.queries[query](value);
            let byValue = queryIndex.get(query);
            if (byValue === undefined) queryIndex.set(query, (byValue = new Map()));
            let keys = byValue.get(queryValue);
            if (keys === undefined) byValue.set(queryValue, (keys = new Set()));
            keys.add(key);
        }
    };

    const removeEntry = (key: string, value: TValue): void => {
        entries.delete(key);
        for (const query of queryNames) {
            const queryValue = schema.queries[query](value);
            const byValue = queryIndex.get(query);
            const keys = byValue?.get(queryValue);
            if (byValue === undefined || keys === undefined) continue;
            keys.delete(key);
            if (keys.size === 0) byValue.delete(queryValue);
            if (byValue.size === 0) queryIndex.delete(query);
        }
    };

    /** Removes the entry under `key` from every index once nothing holds it. */
    const releaseIfUnheld = (key: string): void => {
        const entry = entries.get(key);
        if (entry !== undefined && !isHeld(key, entry)) removeEntry(key, entry);
    };

    const release = (holder: number): void => {
        const holding = holdings.get(holder);
        if (holding === undefined) return;
        holdings.delete(holder);
        if (holding.heldBy === 'watch') {
            const subscribers = watchers.get(holding.key);
            subscribers?.delete(holder);
            if (subscribers?.size === 0) watchers.delete(holding.key);
            releaseIfUnheld(holding.key);
            return;
        }
        const byValue = selectors.get(holding.query);
        const subscribers = byValue?.get(holding.value);
        if (byValue === undefined || subscribers === undefined) return;
        subscribers.delete(holder);
        if (subscribers.size === 0) byValue.delete(holding.value);
        if (byValue.size === 0) selectors.delete(holding.query);
        for (const key of [...(keysWith(holding.query, holding.value) ?? [])]) releaseIfUnheld(key);
    };

    return {
        select: <TQuery extends keyof TQueries>(query: TQuery, value: TQueries[TQuery]) =>
            new Observable<readonly TValue[]>((subscriber) => {
                const holder = nextHolder++;
                holdings.set(holder, { heldBy: 'select', query, value });
                let byValue = selectors.get(query);
                if (byValue === undefined) selectors.set(query, (byValue = new Map()));
                let subscribers = byValue.get(value);
                if (subscribers === undefined) byValue.set(value, (subscribers = new Map()));
                subscribers.set(holder, subscriber);
                subscriber.next(entriesWith(query, value));
                return () => release(holder);
            }),

        watch: (identity) =>
            new Observable<TValue>((subscriber) => {
                const key = schema.keyOf(identity);
                const holder = nextHolder++;
                holdings.set(holder, { heldBy: 'watch', key });
                let subscribers = watchers.get(key);
                if (subscribers === undefined) watchers.set(key, (subscribers = new Map()));
                subscribers.set(holder, subscriber);
                const entry = entries.get(key);
                if (entry !== undefined) subscriber.next(entry);
                return () => release(holder);
            }),

        dropped: (identity) =>
            new Observable<void>((subscriber) => {
                const key = schema.keyOf(identity);
                let subscribers = droppedWatchers.get(key);
                if (subscribers === undefined) droppedWatchers.set(key, (subscribers = new Set()));
                subscribers.add(subscriber);
                return () => {
                    const current = droppedWatchers.get(key);
                    current?.delete(subscriber);
                    if (current?.size === 0) droppedWatchers.delete(key);
                };
            }),

        put: (values) => {
            for (const value of values) {
                const key = schema.keyOf(schema.identityOf(value));
                if (entries.has(key) || !isHeld(key, value)) continue;
                addEntry(key, value);
                for (const subscriber of watchers.get(key)?.values() ?? []) subscriber.next(value);
                notifySelectors(value);
            }
        },

        drop: (identity) => {
            const key = schema.keyOf(identity);
            const entry = entries.get(key);
            if (entry !== undefined) {
                removeEntry(key, entry);
                notifySelectors(entry);
            }
            for (const subscriber of [...(watchers.get(key)?.values() ?? [])]) subscriber.complete();
            for (const subscriber of [...(droppedWatchers.get(key) ?? [])]) {
                subscriber.next();
                subscriber.complete();
            }
        },

        end: () => {
            for (const subscribers of [...watchers.values()])
                for (const subscriber of [...subscribers.values()]) subscriber.complete();
            for (const byValue of [...selectors.values()])
                for (const subscribers of [...byValue.values()])
                    for (const subscriber of [...subscribers.values()]) subscriber.complete();
            for (const subscribers of [...droppedWatchers.values()])
                for (const subscriber of [...subscribers]) subscriber.complete();
            entries.clear();
            queryIndex.clear();
            holdings.clear();
            watchers.clear();
            selectors.clear();
            droppedWatchers.clear();
        },
    };
}

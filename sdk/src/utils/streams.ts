/** A value `streamHas` can compare a field against with `===`. */
export type Primitive = string | number | boolean | bigint | null | undefined;

/**
 * Whether a stream has `value` in its field `key`. In a `filter`, it keeps
 * the stream where it has that value there and types the field as it.
 * `value` is a primitive, compared with `===`.
 *
 * @param key The field.
 * @param value The value the field must have.
 * @returns A predicate for a stream's `filter`.
 */
export const streamHas =
    <TKey extends string, TValue extends Primitive>(key: TKey, value: TValue) =>
    <T extends { [K in TKey]: unknown }>(item: T): item is T & { [K in TKey]: TValue } =>
        item[key] === value;

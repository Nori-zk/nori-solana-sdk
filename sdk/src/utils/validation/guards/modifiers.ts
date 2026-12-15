import { guard, type ValidatorFn } from './core.js';

// ============================================================================
// MODIFIER GUARDS - Wrapper functions that modify validator behavior
// ============================================================================

/**
 * Factory function that creates a type guard validator for optional fields.
 * Returns a ValidatorFn that narrows the type to `T | undefined` on success.
 *
 * The returned validator accepts either the validated type T or `undefined`.
 * Useful for optional fields in schemas.
 *
 * @param validatorFunction - The validator for the non-undefined case
 * @returns ValidatorFn<T | undefined> - Validator function with union type predicate
 *
 * @example
 * const isOptionalString = isOptionalField(isString);
 * // Returns: (val: unknown) => val is string | undefined
 *
 * if (isOptionalString(value)) {
 *   // value is narrowed to type: string | undefined
 * }
 */
export function isOptionalField<T>(
  validatorFunction: ValidatorFn<T>
): ValidatorFn<T | undefined> {
  return guard(function isOptionalField(val: unknown): val is T | undefined {
    return val === undefined ? true : validatorFunction(val);
  });
}

/**
 * Factory function that creates a type guard validator for a field of one of two types.
 *
 * @param first - The validator for one type
 * @param second - The validator for the other
 * @returns ValidatorFn<A | B> - Validator function with union type predicate
 *
 * @example
 * const isRequestId = isEitherField(isNumber, isString);
 * // Returns: (val: unknown) => val is number | string
 */
export function isEitherField<A, B>(first: ValidatorFn<A>, second: ValidatorFn<B>): ValidatorFn<A | B> {
  return guard(function isEitherField(val: unknown): val is A | B {
    return first(val) || second(val);
  });
}

/** The type a validator checks for. */
type Validated<V> = V extends ValidatorFn<infer T> ? T : never;

/**
 * Factory function that creates a type guard validator for a field of one of several types.
 *
 * @param validators - The validator for each type
 * @returns ValidatorFn - Validator function with the union of their type predicates
 *
 * @example
 * const isNotice = isAnyOf(isStarted, isHeartbeat, isWarning);
 */
export function isAnyOf<V extends ValidatorFn<unknown>[]>(...validators: V): ValidatorFn<Validated<V[number]>> {
  return guard(function isAnyOf(val: unknown): val is Validated<V[number]> {
    return validators.some((validator) => validator(val));
  });
}

/**
 * Factory function that creates a type guard validator for a field holding one of a fixed set of values: a string
 * enum's values, or a union of literals.
 *
 * @param values - The values allowed
 * @returns ValidatorFn<T> - Validator function narrowing to the values' type
 *
 * @example
 * const isStageType = isOneOf(['serial-cmd', 'parallel-cmd', 'main-thread']);
 * // Returns: (val: unknown) => val is 'serial-cmd' | 'parallel-cmd' | 'main-thread'
 */
export function isOneOf<T extends string | number | boolean | null>(values: readonly T[]): ValidatorFn<T> {
  return guard(function isOneOf(val: unknown): val is T {
    return values.some((value) => value === val);
  });
}

/**
 * Factory function that creates a type guard validator for a field holding one of an object's own keys: a name in a
 * map of known networks, clusters or chains.
 *
 * @param object - The object whose keys are allowed
 * @returns ValidatorFn - Validator function narrowing to the object's string keys
 *
 * @example
 * const isSolanaNetwork = isKeyOf(SOLANA_NETWORKS);
 * // Returns: (val: unknown) => val is 'mainnet' | 'devnet' | 'testnet'
 */
export function isKeyOf<O extends object>(object: O): ValidatorFn<keyof O & string> {
  return guard(function isKeyOf(val: unknown): val is keyof O & string {
    return typeof val === 'string' && Object.hasOwn(object, val);
  });
}

import { ValidationError } from './ValidationError.js';
import {
  diagnose,
  guard,
  type SchemaNode,
  type SchemaObject,
  type InferSchemaType,
  type ValidatorFn,
} from './guards/index.js';

// ============================================================================
// ASSERT EXACT STRUCTURE - With diagnose for error messages
// ============================================================================

/**
 * Validates that an object exactly matches a schema definition.
 * Uses TypeScript assertion signature to narrow the type on success.
 *
 * This function:
 * 1. Checks that the value is an object (not array, null, or primitive)
 * 2. Validates all required keys are present
 * 3. Validates all values match their schema rules (validators or literals)
 * 4. Rejects any unexpected extra keys
 * 5. Recursively validates nested objects
 *
 * For validator functions (ValidatorFn), uses the diagnose function to provide
 * detailed path-aware error messages. For literal values, checks exact equality.
 *
 * @template S - The schema object type
 * @param obj - The value to validate
 * @param schema - The schema definition (object with validators, literals, or nested schemas)
 * @param context - Human-readable context for error messages (e.g., "Groth16 proof")
 * @param pathPrefix - Internal parameter for recursive path tracking
 * @throws {ValidationError} If validation fails, with detailed error messages
 *
 * @example
 * const schema = {
 *   name: isString,
 *   age: isNumber,
 *   role: "admin" // literal value
 * };
 *
 * assertExactStructure(data, schema, "User");
 * // After this line, data is narrowed to: { name: string; age: number; role: "admin" }
 */
export function assertExactStructure<S extends SchemaObject>(
  obj: unknown,
  schema: S,
  context: string,
  pathPrefix: string = ''
): asserts obj is InferSchemaType<S> {
  assertStructure(obj, schema, context, pathPrefix, 'rejected');
}

/**
 * Validates that an object has at least a schema definition's fields: as `assertExactStructure` checks them, except
 * that keys the schema does not name are allowed, at every level. For data whose producer adds fields over time,
 * such as a block header that gains fields with each fork.
 *
 * @template S - The schema object type
 * @param obj - The value to validate
 * @param schema - The schema definition
 * @param context - Human-readable context for error messages
 * @throws {ValidationError} If validation fails, with detailed error messages
 */
export function assertAtLeastStructure<S extends SchemaObject>(
  obj: unknown,
  schema: S,
  context: string
): asserts obj is InferSchemaType<S> {
  assertStructure(obj, schema, context, '', 'allowed');
}

/**
 * The checks of `assertExactStructure` and `assertAtLeastStructure`: every key the schema names, and keys it does not
 * name rejected or allowed.
 *
 * @param obj - The value to validate
 * @param schema - The schema definition
 * @param context - Human-readable context for error messages
 * @param pathPrefix - Internal parameter for recursive path tracking
 * @param extraKeys - Whether keys the schema does not name are rejected or allowed
 * @throws {ValidationError} If validation fails, with detailed error messages
 */
function assertStructure<S extends SchemaObject>(
  obj: unknown,
  schema: S,
  context: string,
  pathPrefix: string,
  extraKeys: 'rejected' | 'allowed'
): asserts obj is InferSchemaType<S> {
  const errors: string[] = [];

  if (!obj || typeof obj !== 'object' || Array.isArray(obj)) {
    const path = pathPrefix || 'root';
    throw new ValidationError(`${path}: must be an object`);
  }

  const castObj = obj as Record<string, unknown>;
  const actualKeys = Object.keys(castObj);

  // Schemas at this level must be objects to have keys
  const castSchema = schema as Record<string, SchemaNode>;
  const expectedKeys = Object.keys(castSchema);

  for (const key of expectedKeys) {
    // Build path using bracket notation for consistency: root["key"]
    const currentPath = pathPrefix ? `${pathPrefix}["${key}"]` : key;

    const rule = castSchema[key];

    if (!(key in castObj)) {
      if (typeof rule === 'function' && rule(undefined)) continue;
      errors.push(`${currentPath}: missing required key`);
      continue;
    }
    const value = castObj[key];

    if (typeof rule === 'function') {
      // Use diagnose for registered guards - it already provides full path with consistent notation
      const diagnosticErrors = diagnose(rule, value, currentPath);
      if (diagnosticErrors.length > 0) {
        errors.push(...diagnosticErrors);
      }
    } else if (typeof rule === 'object' && rule !== null) {
      // Recursively validate nested objects, passing down the path
      try {
        assertStructure(value, rule, context, currentPath, extraKeys);
      } catch (e: unknown) {
        if (e instanceof ValidationError) {
          // Extract error lines (skip the context header line)
          const lines = e.message.split('\n');
          const errorLines = lines.filter(line => line.trim() && !line.includes('validation failed:'));
          errors.push(...errorLines);
        }
      }
    } else {
      // Exact value comparison for primitives (string, number, boolean, null)
      if (value !== rule) {
        errors.push(
          `${currentPath}: must be exactly ${JSON.stringify(rule)}, got ${JSON.stringify(value)}`
        );
      }
    }
  }

  for (const key of extraKeys === 'rejected' ? actualKeys : []) {
    if (!(key in castSchema)) {
      const currentPath = pathPrefix ? `${pathPrefix}["${key}"]` : key;
      errors.push(`${currentPath}: unexpected extra key`);
    }
  }

  if (errors.length > 0) {
    throw new ValidationError(
      `${context} validation failed:\n${errors.join('\n')}`
    );
  }
}

/**
 * Whether a value exactly matches a schema definition, as `assertExactStructure` checks it, without throwing: for a
 * reader that tries one shape after another.
 *
 * @template S - The schema object type
 * @param obj - The value to check
 * @param schema - The schema definition
 * @returns `true` when the value matches, narrowing it to the schema's type
 */
export function isExactStructure<S extends SchemaObject>(obj: unknown, schema: S): obj is InferSchemaType<S> {
  try {
    assertExactStructure(obj, schema, 'value');
    return true;
  } catch {
    return false;
  }
}

/**
 * Factory function that creates a type guard validator from a schema: a value that exactly matches it. Used where a
 * schema stands for a validator: an array's elements, or one of several shapes.
 *
 * @template S - The schema object type
 * @param schema - The schema definition
 * @returns ValidatorFn<InferSchemaType<S>> - Validator function with the schema's type predicate
 *
 * @example
 * const isVerifiedRequests = isArray(isStructure({ target: isString, value: isString }));
 */
export function isStructure<S extends SchemaObject>(schema: S): ValidatorFn<InferSchemaType<S>> {
  return guard(function isStructure(val: unknown): val is InferSchemaType<S> {
    return isExactStructure(val, schema);
  });
}

/**
 * Whether a value has at least a schema definition's fields, as `assertAtLeastStructure` checks it, without throwing.
 *
 * @template S - The schema object type
 * @param obj - The value to check
 * @param schema - The schema definition
 * @returns `true` when the value has them, narrowing it to the schema's type
 */
export function hasAtLeastStructure<S extends SchemaObject>(obj: unknown, schema: S): obj is InferSchemaType<S> {
  try {
    assertAtLeastStructure(obj, schema, 'value');
    return true;
  } catch {
    return false;
  }
}

/**
 * Factory function that creates a type guard validator from a schema: a value that has at least its fields.
 *
 * @template S - The schema object type
 * @param schema - The schema definition
 * @returns ValidatorFn<InferSchemaType<S>> - Validator function with the schema's type predicate
 */
export function isAtLeastStructure<S extends SchemaObject>(schema: S): ValidatorFn<InferSchemaType<S>> {
  return guard(function isAtLeastStructure(val: unknown): val is InferSchemaType<S> {
    return hasAtLeastStructure(val, schema);
  });
}

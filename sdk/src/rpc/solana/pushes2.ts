import { hasAtLeastStructure, isAnything, isArray, isBigInt, isBoolean, isString } from '../../utils/validation/index.js';

/** Where a push's result was read at: the slot, a `bigint` as the Solana websocket reads a push's integers. */
const contextSchema = { slot: isBigInt };

/** A finalized transaction's logs as `logsSubscribe` pushes them for a mentioned address. */
const logsPushSchema = {
    context: contextSchema,
    value: { signature: isString, err: isAnything, logs: isArray(isString) },
};

/** An account's finalized state as `accountSubscribe` pushes it, in base64. */
const accountPushSchema = {
    context: contextSchema,
    value: { data: isArray(isString), executable: isBoolean, lamports: isBigInt, owner: isString, space: isBigInt },
};

/** A transaction reaching its commitment as `signatureSubscribe` pushes it: its error, or `null` when it succeeded. */
const signaturePushSchema = {
    context: contextSchema,
    value: { err: isAnything },
};

/**
 * A finalized transaction's logs as a `logsSubscribe` subscription's push. Pushes come from outside, so they are
 * checked, not assumed.
 *
 * @param sent The push's result, as the node sent it.
 * @returns The logs, or `undefined` for a push of another shape.
 */
export const decodeLogsPush = (sent: unknown) => (hasAtLeastStructure(sent, logsPushSchema) ? sent : undefined);

/**
 * An account's finalized state as an `accountSubscribe` subscription's push. Pushes come from outside, so they are
 * checked, not assumed.
 *
 * @param sent The push's result, as the node sent it.
 * @returns The account, or `undefined` for a push of another shape.
 */
export const decodeAccountPush = (sent: unknown) => (hasAtLeastStructure(sent, accountPushSchema) ? sent : undefined);

/**
 * A transaction reaching its commitment as a `signatureSubscribe` subscription's push. Pushes come from outside, so
 * they are checked, not assumed.
 *
 * @param sent The push's result, as the node sent it.
 * @returns The status, or `undefined` for a push of another shape.
 */
export const decodeSignaturePush = (sent: unknown) => (hasAtLeastStructure(sent, signaturePushSchema) ? sent : undefined);

/** A finalized transaction's logs that `logsSubscribe` pushes for a mentioned address. */
export type SolanaLogsPush = NonNullable<ReturnType<typeof decodeLogsPush>>;

/** An account's finalized state that `accountSubscribe` pushes in base64. */
export type SolanaAccountPush = NonNullable<ReturnType<typeof decodeAccountPush>>;

/** A transaction reaching its commitment that `signatureSubscribe` pushes: its error, or `null` when it succeeded. */
export type SolanaSignaturePush = NonNullable<ReturnType<typeof decodeSignaturePush>>;

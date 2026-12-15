import { isAtLeastStructure, isBigInt, type ValidatorFn } from '../../utils/validation/index.js';
import { type SolanaSlotPush } from './solanaChanges.impl.js';

/**
 * A slot as `slotSubscribe` pushes it: the slot, its parent and the root, each
 * a `bigint` as the Solana websocket reads a push's integers.
 */
const isSlotPush: ValidatorFn<SolanaSlotPush> = isAtLeastStructure({ parent: isBigInt, root: isBigInt, slot: isBigInt });

/**
 * A slot as a `slotSubscribe` subscription's push. Pushes come from outside, so they are checked, not assumed.
 *
 * @param sent The push's result, as the node sent it.
 * @returns The slot, or `undefined` for one of another shape.
 */
export const decodeSlotPush = (sent: unknown) => (isSlotPush(sent) ? sent : undefined);

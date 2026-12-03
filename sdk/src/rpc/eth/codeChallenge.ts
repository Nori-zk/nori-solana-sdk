import { type Address, getAddressEncoder } from '@solana/kit';
import { sha256 } from 'ethers';

/**
 * The commitment a lock binds to its Solana recipient: `sha256` of the
 * recipient's public key, as a `uint256`. The token bridge keys
 * `lockedTokens` by it and enqueues it as the request's first collection
 * key, and the program's `mint` checks it against the recipient that signs.
 *
 * @param recipient The Solana recipient.
 * @returns The commitment.
 */
export const codeChallengeOf = (recipient: Address): bigint =>
    BigInt(sha256(new Uint8Array(getAddressEncoder().encode(recipient))));

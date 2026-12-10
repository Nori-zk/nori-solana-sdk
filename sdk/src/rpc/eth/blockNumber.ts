import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { map, type Observable } from 'rxjs';
import { EthDataNotFoundError } from './errors.js';
import { ethRpcRead$ } from './ethRpcRead.js';

/**
 * The block an `eth_subscribe` push is about: a new head's `number`, or a
 * log's `blockNumber`, both hex quantities. A pending transaction's push is
 * about no block.
 *
 * @param push A push's result.
 * @returns The block's number, or `undefined`.
 */
export const blockOfPush = (push: unknown): bigint | undefined => {
    if (typeof push !== 'object' || push === null) return undefined;
    const number = 'number' in push ? push.number : undefined;
    const blockNumber = 'blockNumber' in push ? push.blockNumber : undefined;
    const quantity = typeof number === 'string' ? number : typeof blockNumber === 'string' ? blockNumber : undefined;
    if (quantity === undefined) return undefined;
    try {
        return BigInt(quantity);
    } catch {
        return undefined;
    }
};

/**
 * The number of the Ethereum block `tag` names: the latest, or the latest
 * finalized. The bridge proves only finalized state, so a request in a later
 * block waits for finality before any proof can cover it.
 *
 * @param provider The provider read through.
 * @param tag `latest` or `finalized`.
 * @returns The block's number, once; errors with `EthRpcTransportError` when
 *   the read fails, `EthDataNotFoundError` when the node has no such block.
 */
export const blockNumber$ =(provider: EthereumProvider, tag: 'latest' | 'finalized'): Observable<number> =>
    ethRpcRead$(() => provider.getBlock(tag), `Failed to read the ${tag} block.`).pipe(
        map((block) => {
            if (block === null) throw new EthDataNotFoundError(`The node has no ${tag} block.`);
            return block.number;
        })
    );

import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { map, type Observable } from 'rxjs';
import { EthDataNotFoundError } from './errors.js';
import { ethRpcRead$ } from './ethRpcRead.js';

/**
 * Ethereum's latest finalized block: its number and when it was produced.
 *
 * @param provider The provider read through.
 * @returns The block's number and timestamp (unix seconds), once; errors
 *   with `EthRpcTransportError` when the read fails, `EthDataNotFoundError`
 *   when the node has no finalized block.
 */
export const finalizedBlock$ = (provider: EthereumProvider): Observable<{ blockNumber: number; timestamp: number }> =>
    ethRpcRead$(() => provider.getBlock('finalized'), 'Failed to read the finalized block.').pipe(
        map((block) => {
            if (block === null) throw new EthDataNotFoundError('The node has no finalized block.');
            return { blockNumber: block.number, timestamp: block.timestamp };
        })
    );

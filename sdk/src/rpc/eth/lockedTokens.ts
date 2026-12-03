import { NoriTokenBridge__factory } from '@nori-zk/ethereum-solana-bridge';
import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { toBeHex } from 'ethers';
import { type Observable } from 'rxjs';
import { ethRpcRead$ } from './ethRpcRead.js';

/**
 * A recipient's `lockedTokens` entry on the Ethereum token bridge as of a
 * block: the bridge units of every lock made for it up to that block. At a
 * committed proof queue batch's output block, it is the value of the
 * recipient's leaf in that batch.
 *
 * @param provider The Ethereum provider used for the read.
 * @param ethTokenBridgeAddress The `NoriTokenBridge` address.
 * @param codeChallenge The recipient's commitment (`codeChallengeOf`).
 * @param blockNumber The block to read it at.
 * @returns The locked bridge units, once.
 */
export const lockedTokens$ = (
    provider: EthereumProvider,
    ethTokenBridgeAddress: string,
    codeChallenge: bigint,
    blockNumber: number
): Observable<bigint> =>
    ethRpcRead$(
        () =>
            NoriTokenBridge__factory.connect(ethTokenBridgeAddress, provider).lockedTokens(codeChallenge, {
                blockTag: blockNumber,
            }),
        `Failed to read lockedTokens(${toBeHex(codeChallenge, 32)}) from the Ethereum token bridge ${ethTokenBridgeAddress} at block ${blockNumber}.`
    );

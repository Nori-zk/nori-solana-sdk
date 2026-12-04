import { address, type Address } from '@solana/kit';
import { map, NEVER } from 'rxjs';
import { type ProofRequestConnections } from '../proofRequest/connectedRead.js';
import { type ApiMethodTransportSupport } from '../rpc/connection/apiMethodTransportSupport.js';
import {
    dueOn,
    type ReadRetryBackoff,
    startReadThroughConnectionsMachine,
} from '../rpc/connection/operations/readThroughConnections.impl.js';
import { codeChallengeOf } from '../rpc/eth/codeChallenge.js';
import { lockedTokens$ } from '../rpc/eth/lockedTokens.js';
import { LockedTokensGraph } from './lockedTokens.js';

/**
 * Starts reading a recipient's locked tokens on the Ethereum token bridge as
 * of one block through the Ethereum connection, once.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param ethTokenBridgeAddress The `NoriTokenBridge` address.
 * @param recipient The Solana recipient the tokens were locked for.
 * @param blockNumber The finalized block to read them at, e.g. a committed batch's output block.
 * @param backoff How long a failed read waits before reading again.
 * @param transportSupport Which transports its read may go through, and which first (default: any transport in the
 *   configurer's order).
 * @returns The running machine; `current` carries `lockedTokens`, in bridge units. Its controls:
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`.
 * @throws When the configuration cannot serve `transportSupport` (`apiMethodTransportSupport.ts`).
 */
export const createLockedTokensMachine = (
    connections: ProofRequestConnections,
    ethTokenBridgeAddress: string,
    recipient: Address,
    blockNumber: number,
    backoff: ReadRetryBackoff = {},
    transportSupport: ApiMethodTransportSupport = 'any'
) =>
    startReadThroughConnectionsMachine(LockedTokensGraph, {
        connections,
        read: (clients, held) =>
            clients
                .ethereum((provider) =>
                    lockedTokens$(
                        provider,
                        ethTokenBridgeAddress,
                        codeChallengeOf(address(held.recipient)),
                        held.blockNumber
                    )
                )
                .pipe(
                    map((lockedTokens) => ({
                        recipient: held.recipient,
                        blockNumber: held.blockNumber,
                        lockedTokens,
                    }))
                ),
        // A finalized block's state never changes.
        refreshOn: () => dueOn(NEVER),
        needs: ['ethereum'],
        transportSupport,
        backoff,
        // The recipient and the block it is made for are its starting data.
        start: { node: 'loading', data: { recipient, blockNumber, lockedTokens: undefined, failedReads: 0 } },
    });

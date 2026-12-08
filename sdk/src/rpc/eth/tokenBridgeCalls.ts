import { NoriTokenBridge__factory } from '@nori-zk/ethereum-solana-bridge';
import { type Address } from '@solana/kit';
import { defer, type Observable, of } from 'rxjs';
import { type TransactionCall } from '../connection/operations/transactions/transaction.impl.js';
import { codeChallengeOf } from './codeChallenge.js';

/**
 * The token bridge's `lockTokens`: locks `amount` wei of Ether on the
 * Ethereum token bridge for `recipient` on Solana. The lock is bound to the
 * recipient by its code challenge (`codeChallengeOf`), which the program's
 * `mint` checks against the recipient that signs it (`mintCall$`).
 *
 * @param ethTokenBridgeAddress The `NoriTokenBridge` address.
 * @param recipient The Solana recipient the tokens are minted to.
 * @param amount The Ether to lock, in wei.
 * @returns The call, for `createSignerTransactionMachine` or `createWalletTransactionMachine`, once.
 */
export const lockCall$ = (ethTokenBridgeAddress: string, recipient: Address, amount: bigint): Observable<TransactionCall> =>
    defer(() =>
        of({
            to: ethTokenBridgeAddress,
            data: NoriTokenBridge__factory.createInterface().encodeFunctionData('lockTokens', [codeChallengeOf(recipient)]),
            value: amount,
        })
    );

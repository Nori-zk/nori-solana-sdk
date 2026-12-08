import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { map, type Observable, of, switchMap } from 'rxjs';
import { ethRpcRead$ } from './ethRpcRead.js';
import { type EthereumTransactionReceipt, transactionReceipt$ } from './transactionReceipt.js';

/**
 * A transaction followed on Ethereum by its hash, as the last read found
 * it: its sender and nonce (`''` and `undefined` until the node has known
 * it), its receipt once mined, and the sender's mined nonce.
 */
export type TransactionFollow = {
    transactionHash: string;
    from: string;
    nonce: number | undefined;
    receipt: EthereumTransactionReceipt | undefined;
    minedNonce: number;
};

/** A transaction known only by its hash, before its first read. */
export const transactionFollowOf = (transactionHash: string): TransactionFollow => ({
    transactionHash,
    from: '',
    nonce: undefined,
    receipt: undefined,
    minedNonce: 0,
});

/**
 * One read of a transaction followed by its hash. Without its sender yet,
 * it first asks the node for the transaction, which gives its sender and
 * nonce. Then it reads the sender's mined nonce, then the receipt: a
 * transaction mined between two reads is never taken for replaced.
 *
 * @param provider The provider read through.
 * @param follow The transaction as the last read found it.
 * @returns The transaction as this read finds it, once.
 */
export function transactionFollow$(provider: EthereumProvider, follow: TransactionFollow): Observable<TransactionFollow> {
    const sender$: Observable<Pick<TransactionFollow, 'from' | 'nonce'>> =
        follow.from !== ''
            ? of(follow)
            : ethRpcRead$(() => provider.getTransaction(follow.transactionHash), 'Failed to read the transaction.').pipe(
                  map((known) => (known === null ? follow : { from: known.from, nonce: known.nonce }))
              );
    return sender$.pipe(
        switchMap(({ from, nonce }) =>
            (from === ''
                ? of(follow.minedNonce)
                : ethRpcRead$(() => provider.getTransactionCount(from, 'latest'), "Failed to read the sender's mined nonce.")
            ).pipe(
                switchMap((minedNonce) =>
                    transactionReceipt$(provider, follow.transactionHash).pipe(
                        map((receipt): TransactionFollow => ({ ...follow, from, nonce, minedNonce, receipt }))
                    )
                )
            )
        )
    );
}

/** Another transaction took its nonce: the sender's mined nonce moved past its own with no receipt for it. */
export const replaced = (follow: Pick<TransactionFollow, 'receipt' | 'nonce' | 'minedNonce'>) =>
    follow.receipt === undefined && follow.nonce !== undefined && follow.minedNonce > follow.nonce;

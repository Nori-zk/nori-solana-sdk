import { type AccountInfoBase, type AccountInfoWithBase64EncodedData, type Address } from '@solana/kit';
import { map, type Observable } from 'rxjs';
import { type SolanaAccountPush } from './solanaChanges.impl.js';
import { type SolanaRpc } from './transport/http.js';
import { solanaRpcRead$ } from './solanaRpcRead.js';

/** An account as the cluster holds it, at `finalized` commitment. */
export interface SolanaAccount {
    lamports: bigint;
    /** The program that owns it, base58. */
    owner: string;
    /** Its data, base64. */
    data: string;
    executable: boolean;
    space: bigint;
}

/**
 * An account from what a node gives for it in base64: `getAccountInfo`'s
 * value, or an `accountSubscribe` push's.
 *
 * @param value The node's value for the account; `null` when none exists at the address.
 * @returns The account, or `undefined` when none exists.
 */
const accountOf = (value: (AccountInfoBase & AccountInfoWithBase64EncodedData) | null): SolanaAccount | undefined =>
    value === null
        ? undefined
        : {
              lamports: value.lamports,
              owner: value.owner,
              data: value.data[0],
              executable: value.executable,
              space: value.space,
          };

/**
 * An account, at `finalized` commitment.
 *
 * @param rpc The Solana RPC used for the read.
 * @param address The account.
 * @returns The account, or `undefined` when none exists at the address, once.
 */
export const account$ = (rpc: SolanaRpc, address: Address): Observable<SolanaAccount | undefined> =>
    solanaRpcRead$(
        (abortSignal) =>
            rpc.getAccountInfo(address, { encoding: 'base64', commitment: 'finalized' }).send({ abortSignal }),
        `Failed to read the account ${address}.`
    ).pipe(map(({ value }) => accountOf(value)));

/**
 * The account an `accountSubscribe` push carries, at the commitment and in
 * the encoding the subscription asked for (`finalized`, base64, as
 * `account$` reads it). A node pushes a closed account with no lamports,
 * where `getAccountInfo` answers that none exists.
 *
 * @param pushed The push.
 * @returns The account, or `undefined` when none exists at the address.
 */
export const pushedAccount = ({ value }: SolanaAccountPush): SolanaAccount | undefined =>
    accountOf(value.lamports === 0n ? null : value);

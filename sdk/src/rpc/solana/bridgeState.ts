import { type Account, type Address, parseBase64RpcAccount } from '@solana/kit';
import { map, type Observable, switchMap } from 'rxjs';
import {
    decodeNoriSolTokenBridge,
    fetchNoriSolTokenBridge,
    NORI_SOL_TOKEN_BRIDGE_DISCRIMINATOR,
    type NoriSolTokenBridge,
} from '../../program/accounts/noriSolTokenBridge.js';
import { TOKEN_PROGRAM_ADDRESS } from '../../program/programs/token.js';
import { assertProgramAccount } from './accountChecks.js';
import { stateAddress$ } from './programAddresses.js';
import { type SolanaAccountPush } from './solanaChanges.impl.js';
import { type SolanaRpc } from './transport/http.js';
import { solanaRpcRead$ } from './solanaRpcRead.js';

/**
 * The bridge state a decoded state account holds, once it is checked to be
 * the program's state account.
 *
 * @param account The decoded state account.
 * @param programAddress The Nori Solana bridge program address.
 * @returns The bridge state.
 * @throws SolanaAccountMismatchError When the account is not the program's state account.
 */
const bridgeStateOf = (account: Account<NoriSolTokenBridge>, programAddress: Address): NoriSolTokenBridge => {
    assertProgramAccount(account, programAddress, NORI_SOL_TOKEN_BRIDGE_DISCRIMINATOR);
    return account.data;
};

/**
 * The bridge program's state account, at `finalized` commitment.
 *
 * @param rpc The Solana RPC used for the read.
 * @param programAddress The Nori Solana bridge program address.
 * @returns The decoded bridge state, including its queue cursor and proof queue batch count, once.
 */
export const bridgeState$ = (
    rpc: SolanaRpc,
    programAddress: Address = TOKEN_PROGRAM_ADDRESS
): Observable<NoriSolTokenBridge> =>
    stateAddress$(programAddress).pipe(
        switchMap((address) =>
            solanaRpcRead$(
                (abortSignal) => fetchNoriSolTokenBridge(rpc, address, { commitment: 'finalized', abortSignal }),
                'Failed to read the bridge state.'
            )
        ),
        map((account) => bridgeStateOf(account, programAddress))
    );

/**
 * The bridge state an `accountSubscribe` push on the state account carries,
 * at the commitment and in the encoding `bridgeState$` reads it in
 * (`finalized`, base64).
 *
 * @param stateAddress The state account.
 * @param pushed The push.
 * @param programAddress The Nori Solana bridge program address.
 * @returns The bridge state.
 * @throws SolanaAccountMismatchError When the account is not the program's state account.
 */
export const pushedBridgeState = (
    stateAddress: Address,
    pushed: SolanaAccountPush,
    programAddress: Address = TOKEN_PROGRAM_ADDRESS
): NoriSolTokenBridge => bridgeStateOf(decodeNoriSolTokenBridge(parseBase64RpcAccount(stateAddress, pushed.value)), programAddress);

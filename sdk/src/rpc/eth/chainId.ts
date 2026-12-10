import { map, type Observable } from 'rxjs';

/**
 * A chain id as an Ethereum endpoint answers it (`eth_chainId`, or a wallet's `chainChanged`), in decimal: a hex or
 * decimal string, or a number.
 *
 * @param answer What the endpoint answered.
 * @returns The chain id in decimal.
 * @throws When the answer is no chain id.
 */
export const chainIdOf = (answer: unknown): string => {
    if (typeof answer === 'string' || typeof answer === 'number' || typeof answer === 'bigint') return BigInt(answer).toString();
    throw new Error(`The endpoint answered a chain id that is none: ${String(answer)}.`);
};

/**
 * The chain an Ethereum endpoint is on: its `eth_chainId`, asked through
 * whatever sends its requests (an RPC URL, the wallet or a websocket), as the
 * chain id in decimal.
 *
 * @param request$ One `eth_chainId` request, its answer as the endpoint gives it.
 * @returns The chain id, once; errors when the endpoint cannot be reached or answers no chain id.
 */
export const chainId$ = (request$: (method: 'eth_chainId') => Observable<unknown>): Observable<string> =>
    request$('eth_chainId').pipe(map(chainIdOf));

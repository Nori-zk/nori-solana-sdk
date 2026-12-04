import { map, type Observable } from 'rxjs';

/**
 * The chain an Ethereum endpoint is on: its `eth_chainId`, asked through
 * whatever sends its requests (an RPC URL, the wallet or a websocket), as the
 * chain id in decimal.
 *
 * @param request$ One `eth_chainId` request, its result as a number.
 * @returns The chain id, once; errors when the endpoint cannot be reached.
 */
export const chainId$ = (request$: (method: 'eth_chainId') => Observable<bigint>): Observable<string> =>
    request$('eth_chainId').pipe(map((chainId) => chainId.toString()));

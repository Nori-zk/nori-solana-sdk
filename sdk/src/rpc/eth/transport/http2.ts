import { type RunningMachine } from '@yaw-rx/ystate';
import { FetchRequest, type GetUrlResponse, JsonRpcProvider, Network } from 'ethers';
import { defer, filter, map, type Observable } from 'rxjs';
import { type EthereumProvider, parseRpcUrl } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import {
    type GrantedSend,
    parseRetryAfterMs,
    type RequestResult,
    TOO_MANY_REQUESTS,
} from '../../connection/transport/http/grants2.js';
import { type HealthCheckTimings, resolveHealthCheckTimings } from '../../connection/healthCheckTimings2.js';
import { LIMIT_EXCEEDED } from '../eip1193.js';
import { HttpConnectionGraph, type HttpConnectionState } from '../../connection/transport/http/httpConnection2.js';
import { type HttpConnection, httpConnection } from '../../connection/transport/http/httpConnection.impl2.js';
import { decodeJsonRpcError } from '../../connection/transport/websocket/jsonRpc2.js';
import { type HttpTransport, type TransportOnChain } from '../../connection/transport/transport2.js';
import { chainId$ } from '../chainId.js';
import { type NetworkMachine } from '../../connection/network.impl2.js';
import { isNode } from '@yaw-rx/ystate/selectors';

/**
 * The expected chain, the HTTP(S) RPC URL to read through, and timings.
 *
 * @template TChainId The expected chain.
 */
export interface EthereumHttpOptions<TChainId extends bigint = bigint> extends HealthCheckTimings {
    /** The chain the proof request queue lives on. */
    expectedChainId: TChainId;
    /** The HTTP(S) RPC URLs, in the order the connection tries them: a failed check moves on to the next. */
    rpcUrls: string[];
}

/** The Ethereum HTTP connection's state: a node of the HTTP connection graph and its data. */
export type EthereumHttpConnectionState = HttpConnectionState;

/** How ethers fetches a URL, before any request goes through the grants. */
const getUrl = FetchRequest.createGetUrlFunc();

/** The one JSON-RPC call a request body carries: its id, and what it asks (its method and params) as the key two calls asking the same share. */
interface JsonRpcCall {
    id: unknown;
    key: string;
}

/**
 * The ethers raw client (a `FetchRequest`) for `uri`, every request of which goes through the grants (`send$`).
 * Ethers fetches through `getUrlFunc`, which takes a promise, so the grants' answer becomes one here; a request
 * cancelled while it waits for its turn is never sent. Every request times out once sent, so one to a node that
 * stopped answering fails and reports it instead of hanging. A call asking what another call already waiting or in
 * flight asks joins it (ethers' own deduplication works per client, and each machine has its own), and gets the
 * answer under its own id.
 *
 * @param uri The HTTP(S) RPC URL.
 * @param timeoutMs How long a request may take, once sent.
 * @param send$ Sends a request on its tenant machine's turn.
 * @returns The ethers raw client.
 */
function grantedRawClient(uri: string, timeoutMs: number, send$: GrantedSend<GetUrlResponse>): FetchRequest {
    const fetchRequest = new FetchRequest(parseRpcUrl(uri));
    fetchRequest.timeout = timeoutMs;
    fetchRequest.getUrlFunc = (request, signal) => {
        const call = callOf(request.body);
        return new Promise<GetUrlResponse>((resolve, reject) => {
            const sending = send$(() => defer(() => getUrl(request, signal)), call?.key)
                .pipe(map((response) => (call === undefined ? response : answeredAs(response, call.id))))
                .subscribe({
                    next: resolve,
                    error: reject,
                });
            signal?.addListener(() => {
                sending.unsubscribe();
                reject(new Error(`The request to ${uri} was cancelled.`));
            });
        });
    };
    return fetchRequest;
}

/**
 * The ethers client (a `JsonRpcProvider`) over the ethers raw client. The URL's chain is fixed, so ethers is given it
 * up front and never re-detects it.
 *
 * @param rawClient The ethers raw client.
 * @param expectedChainId The chain it serves.
 * @returns The ethers client.
 */
function createClient(rawClient: FetchRequest, expectedChainId: bigint): JsonRpcProvider {
    // One call per request: each takes its own turn, and a call the node turns away is sent again on its own.
    return new JsonRpcProvider(rawClient, undefined, {
        staticNetwork: Network.from(expectedChainId),
        batchMaxCount: 1,
    });
}

/**
 * The one JSON-RPC call a request body carries: its id, and what it asks
 * (its method and params) as the key two calls asking the same share.
 *
 * @param body The request's body.
 * @returns The call, or `undefined` for a body that is not one call.
 */
function callOf(body: Uint8Array | null): JsonRpcCall | undefined {
    if (body === null) return undefined;
    let payload: unknown;
    try {
        payload = JSON.parse(new TextDecoder().decode(body));
    } catch {
        return undefined;
    }
    if (typeof payload !== 'object' || payload === null || Array.isArray(payload) || !('method' in payload))
        return undefined;
    const id = 'id' in payload ? payload.id : undefined;
    const params = 'params' in payload ? payload.params : undefined;
    return { id, key: JSON.stringify([payload.method, params]) };
}

/**
 * A shared answer as the caller's own: its reply carrying the caller's
 * call id, which ethers matches replies to calls by.
 *
 * @param response The answer, to whichever call was sent.
 * @param id The caller's call id.
 * @returns The answer with the caller's id.
 */
function answeredAs(response: GetUrlResponse, id: unknown): GetUrlResponse {
    if (response.body === null) return response;
    let reply: unknown;
    try {
        reply = JSON.parse(new TextDecoder().decode(response.body));
    } catch {
        return response;
    }
    if (typeof reply !== 'object' || reply === null || Array.isArray(reply)) return response;
    return { ...response, body: new TextEncoder().encode(JSON.stringify({ ...reply, id })) };
}

/**
 * Whether an Ethereum RPC node turned a request away for too many requests:
 * ethers' fetch answers with the HTTP response, its status included.
 *
 * @param outcome How the request came back.
 * @returns `true` for HTTP 429.
 */
const turnedAway = (outcome: RequestResult<GetUrlResponse>): boolean =>
    'answered' in outcome && (outcome.answered.statusCode === TOO_MANY_REQUESTS || limitedInBody(outcome.answered.body));

/**
 * Whether a JSON-RPC reply says the node turned the call away for too many
 * requests: EIP-1474's "Limit exceeded" (-32005), or 429, inside a 200.
 *
 * @param body The reply's body.
 * @returns `true` when it does.
 */
function limitedInBody(body: Uint8Array | null): boolean {
    if (body === null) return false;
    let reply: unknown;
    try {
        reply = JSON.parse(new TextDecoder().decode(body));
    } catch {
        return false;
    }
    return (Array.isArray(reply) ? reply : [reply]).some((message: unknown) => {
        const code = decodeJsonRpcError(message)?.code;
        return code === LIMIT_EXCEEDED || code === TOO_MANY_REQUESTS;
    });
}

/**
 * How long an Ethereum RPC node that turned a request away asked to be left
 * alone: its `Retry-After` header.
 *
 * @param outcome How the request came back.
 * @returns The wait in ms, or `undefined` when it gave none.
 */
const retryAfterMs = (outcome: RequestResult<GetUrlResponse>): number | undefined =>
    'answered' in outcome ? parseRetryAfterMs(outcome.answered.headers['retry-after']) : undefined;

/**
 * The Ethereum RPC URLs reads go through, with their running HTTP connection machine.
 *
 * @template TChainId The expected chain.
 */
export interface EthereumHttp<TChainId extends bigint = bigint>
    extends HttpTransport<
            typeof HttpConnectionGraph.nodes,
            typeof HttpConnectionGraph.edges,
            HttpConnection<FetchRequest>,
            FetchRequest,
            EthereumProvider
        >,
        TransportOnChain<TChainId> {
    /** Each second's count of the requests to the URL, and the rate after it. */
    load$: HttpConnection<FetchRequest>['load$'];
}

/**
 * Opens the Ethereum RPC URLs reads go through and runs their HTTP
 * connection machine, which moves on to the next URL when a check fails. A
 * URL's chain is fixed, so ethers is given it up front and never re-detects
 * it; the connection's chain is asked with a raw `eth_chainId`.
 *
 * @param options The expected chain, the RPC URLs and timings.
 * @param network The running network machine the connection follows.
 * @returns
 *   - `connection`: the running HTTP connection machine.
 *   - `connectionProbe`: its running probe.
 *   - `expectedChain`: the expected chain.
 *   - `rawClient$(tenantMachine)`: the ethers raw client (a `FetchRequest`) of the URL the connection serves, each
 *     time it serves; every request through it takes the tenant machine's turn.
 *   - `client$(tenantMachine)`: the ethers client (a `JsonRpcProvider`) over the ethers raw client of the URL the
 *     connection serves, each time it serves; every request through it takes the tenant machine's turn.
 *   - `load$`: each second's count of the requests to the URL, and the rate after it.
 *   - `stop()`: stops the machine.
 */
export function ethereumHttp<TChainId extends bigint>(options: EthereumHttpOptions<TChainId>, network: NetworkMachine): EthereumHttp<TChainId> {
    const { expectedChainId, rpcUrls } = options;
    const { requestTimeoutMs } = resolveHealthCheckTimings(options);

    // One ethers client per ethers raw client; the grants give one raw client per URL, settings and tenant machine.
    const clients = new WeakMap<FetchRequest, JsonRpcProvider>();
    const client = (rawClient: FetchRequest): JsonRpcProvider => {
        const made = clients.get(rawClient);
        if (made !== undefined) return made;
        const created = createClient(rawClient, expectedChainId);
        clients.set(rawClient, created);
        return created;
    };

    const connection = httpConnection({
        ...options,
        urls: rpcUrls,
        transport: {
            createRawClient: (uri, send$) => grantedRawClient(uri, requestTimeoutMs, send$),
            turnedAway,
            retryAfterMs,
        },
        expectedChain: expectedChainId.toString(),
        askChain: (rawClient) => chainId$((method) => defer(() => client(rawClient).send(method, []))),
        networkWentOffline$: network.state$.pipe(filter(isNode('offline'))),
        networkCameOnline$: network.state$.pipe(filter(isNode('online'))),
    });

    return {
        connection,
        /** The connection's checks, each one shown as it happens. */
        connectionProbe: connection.connectionProbe,
        expectedChain: expectedChainId,
        rawClient$: connection.rawClient$,
        client$: (tenantMachine: RunningMachine): Observable<EthereumProvider> => connection.rawClient$(tenantMachine).pipe(map(client)),
        load$: connection.load$,
        stop: () => connection.stop(),
    } satisfies EthereumHttp<TChainId>;
}

import {
    createDefaultRpcTransport,
    createSolanaRpcFromTransport,
    isSolanaError,
    type RpcResponse,
    type RpcTransport,
    SOLANA_ERROR__RPC__TRANSPORT_HTTP_ERROR,
} from '@solana/kit';
import { type RunningMachine } from '@yaw-rx/ystate';
import { defer, filter, finalize, from, map, type Observable } from 'rxjs';
import { SOLANA_NETWORKS } from '../../../chains/solana.const.js';
import {
    type GrantedSend,
    parseRetryAfterMs,
    type RequestResult,
    TOO_MANY_REQUESTS,
} from '../../connection/transport/http/grants2.js';
import { type HealthCheckTimings, resolveHealthCheckTimings } from '../../connection/healthCheckTimings2.js';
import { HttpConnectionGraph, type HttpConnectionState } from '../../connection/transport/http/httpConnection2.js';
import { type HttpConnection, httpConnection } from '../../connection/transport/http/httpConnection.impl2.js';
import { type HttpTransport, type TransportOnChain } from '../../connection/transport/transport2.js';
import { type NetworkMachine } from '../../connection/network.impl2.js';
import { SolanaRpcTransportError } from '../errors.js';
import { solanaRpcRead$ } from '../solanaRpcRead.js';
import { isNode } from '@yaw-rx/ystate/selectors';

/** The public Solana clusters, their public RPC endpoints and genesis hashes. */
export const PUBLIC_SOLANA_CLUSTERS = {
    mainnet: {
        rpcUrl: 'https://api.mainnet-beta.solana.com',
        genesisHash: SOLANA_NETWORKS.mainnet.genesisHash,
    },
    devnet: {
        rpcUrl: 'https://api.devnet.solana.com',
        genesisHash: SOLANA_NETWORKS.devnet.genesisHash,
    },
    testnet: {
        rpcUrl: 'https://api.testnet.solana.com',
        genesisHash: SOLANA_NETWORKS.testnet.genesisHash,
    },
} as const;

/** A public Solana cluster. */
export type SolanaCluster = keyof typeof PUBLIC_SOLANA_CLUSTERS;

/**
 * A public cluster to read from: through its public endpoint unless `rpcUrls` are given.
 *
 * @template TCluster The cluster.
 */
export interface PublicSolanaClusterHttpOptions<TCluster extends SolanaCluster = SolanaCluster> extends HealthCheckTimings {
    cluster: TCluster;
    /** The endpoints to read through (default: the cluster's public endpoint, when left out). */
    rpcUrls?: string[];
}

/**
 * Any other cluster to read from (e.g. a local validator): through `rpcUrls`, checked against its `expectedGenesisHash`.
 *
 * @template TGenesisHash The cluster's genesis hash.
 */
export interface OtherSolanaClusterHttpOptions<TGenesisHash extends string = string> extends HealthCheckTimings {
    rpcUrls: string[];
    expectedGenesisHash: TGenesisHash;
}

/**
 * Which Solana cluster to read from, and through which endpoints:
 *
 * - a public cluster, through its public endpoint unless `rpcUrls` are given;
 * - any other cluster (e.g. a local validator), through `rpcUrls`, checked
 *   against its `expectedGenesisHash`.
 *
 * With several endpoints, a failed check moves on to the next one.
 *
 * @template TCluster The public cluster, when it is one.
 * @template TGenesisHash The other cluster's genesis hash, when it is another.
 */
export type SolanaHttpOptions<TCluster extends SolanaCluster = SolanaCluster, TGenesisHash extends string = string> =
    | PublicSolanaClusterHttpOptions<TCluster>
    | OtherSolanaClusterHttpOptions<TGenesisHash>;

/** The Solana HTTP connection's state: a node of the HTTP connection graph and its data. */
export type SolanaHttpConnectionState = HttpConnectionState;

/**
 * The default HTTP transport for `rpcUrl`, its requests failing with
 * `SolanaRpcTransportError` when they get no response or take longer than
 * `timeoutMs`.
 *
 * `fetch` rejects with a plain `TypeError` when a request never reaches the
 * node, and its message differs between runtimes, so it cannot be told
 * apart from other errors once it has left the transport. Inside the
 * transport nothing runs but the request itself, so any error here that is
 * not a `SolanaError` (which the transport raises for HTTP error responses)
 * is a failed request. A request the caller aborted is passed on as is.
 *
 * @param rpcUrl HTTP(S) URL of the Solana RPC node.
 * @param timeoutMs How long a request may take before it counts as unanswered.
 * @returns The transport.
 */
function createTransportNamingUnansweredRequests(rpcUrl: string, timeoutMs: number): RpcTransport {
    const transport = createDefaultRpcTransport({ url: rpcUrl });
    return async (config) => {
        const timedOut = new AbortController();
        const timer = setTimeout(
            () => timedOut.abort(new Error(`The request to ${rpcUrl} took over ${timeoutMs} ms.`)),
            timeoutMs
        );
        const forwardAbort = () => timedOut.abort(config.signal?.reason);
        config.signal?.addEventListener('abort', forwardAbort);
        try {
            return await transport({ ...config, signal: timedOut.signal });
        } catch (error) {
            if (isSolanaError(error) || config.signal?.aborted) throw error;
            throw new SolanaRpcTransportError(`The request to ${rpcUrl} got no response.`, error);
        } finally {
            clearTimeout(timer);
            config.signal?.removeEventListener('abort', forwardAbort);
        }
    };
}

/**
 * The kit raw client (an `RpcTransport`) for `uri`, every request of which goes through the
 * grants (`send$`), failing with `SolanaRpcTransportError` when it gets no
 * response. Kit takes a transport that returns a promise, so the grants'
 * answer becomes one here; a request aborted while it waits for its turn is
 * never sent.
 *
 * @param uri HTTP(S) URL of the Solana RPC node.
 * @param timeoutMs How long a request may take, once sent, before it counts as unanswered.
 * @param send$ Sends a request on its tenant machine's turn.
 * @returns The kit raw client.
 */
function grantedRawClient(uri: string, timeoutMs: number, send$: GrantedSend<unknown>): RpcTransport {
    const transport = createTransportNamingUnansweredRequests(uri, timeoutMs);
    const granted: RpcTransport = <TResponse>(config: Parameters<RpcTransport>[0]) =>
        new Promise<RpcResponse<TResponse>>((resolve, reject) => {
            // A request may be shared with others asking the same, so it runs on its own signal,
            // aborted only once no one waits for it; each caller's signal drops that caller only.
            const sending = send$(
                () =>
                    defer(() => {
                        const shared = new AbortController();
                        return from(transport<TResponse>({ ...config, signal: shared.signal })).pipe(
                            finalize(() => shared.abort())
                        );
                    }),
                coalescingKey(config.payload)
            ).subscribe({
                next: resolve,
                error: reject,
            });
            config.signal?.addEventListener(
                'abort',
                () => {
                    sending.unsubscribe();
                    reject(config.signal?.reason);
                },
                { once: true }
            );
        });
    return granted;
}

/**
 * The client: kit's RPC over the raw client.
 *
 * @param rawClient The kit raw client.
 * @returns The kit client.
 */
const createClient = (rawClient: RpcTransport) => createSolanaRpcFromTransport(rawClient);

/**
 * What a JSON-RPC request asks, as a key: its method and params, so two
 * requests asking the same share one answer. A bigint is written as text.
 *
 * @param payload The request kit sends.
 * @returns The key, or `undefined` for a payload that is not one request.
 */
function coalescingKey(payload: unknown): string | undefined {
    if (typeof payload !== 'object' || payload === null || !('method' in payload)) return undefined;
    const params = 'params' in payload ? payload.params : undefined;
    return JSON.stringify([payload.method, params], (_key, value: unknown) =>
        typeof value === 'bigint' ? `${value.toString()}n` : value
    );
}

/**
 * Whether a Solana RPC node turned a request away for too many requests:
 * kit raises an HTTP error response as a `SolanaError` carrying its status.
 *
 * @param outcome How the request came back.
 * @returns `true` for HTTP 429.
 */
const turnedAway = (outcome: RequestResult<unknown>): boolean =>
    'failed' in outcome &&
    isSolanaError(outcome.failed, SOLANA_ERROR__RPC__TRANSPORT_HTTP_ERROR) &&
    outcome.failed.context.statusCode === TOO_MANY_REQUESTS;

/**
 * How long a Solana RPC node that turned a request away asked to be left
 * alone: its `Retry-After`, which kit's HTTP error carries in its headers.
 *
 * @param outcome How the request came back.
 * @returns The wait in ms, or `undefined` when it gave none.
 */
const retryAfterMs = (outcome: RequestResult<unknown>): number | undefined =>
    'failed' in outcome && isSolanaError(outcome.failed, SOLANA_ERROR__RPC__TRANSPORT_HTTP_ERROR)
        ? parseRetryAfterMs(outcome.failed.context.headers.get('retry-after'))
        : undefined;

/**
 * Whether a request reached a Solana RPC node: an answer did, and so did an
 * HTTP error response, which kit raises as a `SolanaError` carrying its
 * status; any other failure (the network, a timeout) did not.
 *
 * @param outcome How the request came back.
 * @returns `true` when the node answered.
 */
const reachedEndpoint = (outcome: RequestResult<unknown>): boolean =>
    'answered' in outcome || isSolanaError(outcome.failed, SOLANA_ERROR__RPC__TRANSPORT_HTTP_ERROR);

/** The kit client reads go through. */
export type SolanaRpc = ReturnType<typeof createClient>;

/**
 * The chain of a Solana RPC URL: its genesis hash.
 *
 * @param client The kit client of the RPC URL.
 * @returns The genesis hash, once; errors when it cannot be reached.
 */
const genesisHash$ = (client: SolanaRpc): Observable<string> =>
    solanaRpcRead$((abortSignal) => client.getGenesisHash().send({ abortSignal }), 'Failed to read the genesis hash.');

/**
 * The Solana RPC endpoints reads go through, with their running HTTP connection machine.
 *
 * @template TGenesisHash The expected chain: its genesis hash.
 */
export interface SolanaHttp<TGenesisHash extends string = string>
    extends HttpTransport<
            typeof HttpConnectionGraph.nodes,
            typeof HttpConnectionGraph.edges,
            HttpConnection<RpcTransport>,
            RpcTransport,
            SolanaRpc
        >,
        TransportOnChain<TGenesisHash> {
    /** Each second's count of the requests to its endpoints, and the rate after it. */
    load$: HttpConnection<RpcTransport>['load$'];
}

/**
 * Opens the Solana RPC endpoints reads go through and runs their HTTP
 * connection machine. Solana wallets do not serve reads, so reads always go
 * through an RPC node: the cluster's public endpoint, unless the app gives
 * its own. The connection's chain is the genesis hash of the RPC URL it is
 * on. Every request times out, so one to a node that stopped answering
 * fails instead of hanging.
 *
 * @param options The cluster and endpoints, and timings.
 * @param network The running network machine the connection follows.
 * @returns
 *   - `connection`: the running HTTP connection machine; `ready` names the URL that passed its check.
 *   - `connectionProbe`: its running probe.
 *   - `expectedChain`: the expected chain, its genesis hash.
 *   - `rawClient$(tenantMachine)`: the kit raw client (an `RpcTransport`) of the URL the connection serves, each time
 *     it serves; every request through it takes the tenant machine's turn.
 *   - `client$(tenantMachine)`: the kit client over the kit raw client of the URL the connection serves, each time it
 *     serves; every request through it takes the tenant machine's turn.
 *   - `load$`: each second's count of the requests to its endpoints, and the rate after it.
 *   - `stop()`: stops the machine.
 */
export function solanaHttp<TCluster extends SolanaCluster = never, TGenesisHash extends string = never>(
    options: SolanaHttpOptions<TCluster, TGenesisHash>,
    network: NetworkMachine
): SolanaHttp<(typeof PUBLIC_SOLANA_CLUSTERS)[TCluster]['genesisHash'] | TGenesisHash> {
    const [rpcUrls, expectedGenesisHash] =
        'cluster' in options
            ? [
                  options.rpcUrls ?? [PUBLIC_SOLANA_CLUSTERS[options.cluster].rpcUrl],
                  PUBLIC_SOLANA_CLUSTERS[options.cluster].genesisHash,
              ]
            : [options.rpcUrls, options.expectedGenesisHash];
    if (rpcUrls.length === 0) throw new RangeError('At least one Solana RPC URL is needed.');

    const { requestTimeoutMs } = resolveHealthCheckTimings(options);

    // One kit client per kit raw client; the grants give one raw client per URL, settings and tenant machine.
    const clients = new WeakMap<RpcTransport, SolanaRpc>();
    const client = (rawClient: RpcTransport): SolanaRpc => {
        const made = clients.get(rawClient);
        if (made !== undefined) return made;
        const created = createClient(rawClient);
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
            reachedEndpoint,
        },
        expectedChain: expectedGenesisHash,
        askChain: (rawClient) => genesisHash$(client(rawClient)),
        networkWentOffline$: network.state$.pipe(filter(isNode('offline'))),
        networkCameOnline$: network.state$.pipe(filter(isNode('online'))),
    });

    return {
        connection,
        /** The connection's checks, each one shown as it happens. */
        connectionProbe: connection.connectionProbe,
        expectedChain: expectedGenesisHash,
        rawClient$: connection.rawClient$,
        client$: (tenantMachine: RunningMachine): Observable<SolanaRpc> => connection.rawClient$(tenantMachine).pipe(map(client)),
        load$: connection.load$,
        stop: () => connection.stop(),
    } satisfies SolanaHttp<(typeof PUBLIC_SOLANA_CLUSTERS)[TCluster]['genesisHash'] | TGenesisHash>;
}

import { PUBLIC_SOLANA_CLUSTERS, type SolanaCluster } from '../solana/transport/http.js';
import { type RequestTransport, type SubscriptionTransport } from './apiMethodTransportSupport.js';
import { type ConnectionsOptions } from './connections.js';

/** Whether a value is a `T`. */
type Guard<T> = (value: unknown) => value is T;

const isText: Guard<string> = (value): value is string => typeof value === 'string' && value !== '';
const isPositiveNumber: Guard<number> = (value): value is number => typeof value === 'number' && Number.isFinite(value) && value > 0;
const isPositiveInteger: Guard<number> = (value): value is number => isPositiveNumber(value) && Number.isInteger(value);
const isPositiveBigint: Guard<bigint> = (value): value is bigint => typeof value === 'bigint' && value > 0n;

const isOneOf =
    <T extends string>(values: readonly T[]): Guard<T> =>
    (value): value is T =>
        values.some((each) => each === value);

const isUrlOf =
    (...protocols: string[]): Guard<string> =>
    (value): value is string =>
        typeof value === 'string' && URL.canParse(value) && protocols.includes(new URL(value).protocol);

const isListOf =
    <T>(item: Guard<T>): Guard<T[]> =>
    (value): value is T[] =>
        Array.isArray(value) && value.every(item);

const isNonEmptyListOf =
    <T>(item: Guard<T>): Guard<T[]> =>
    (value): value is T[] =>
        isListOf(item)(value) && value.length > 0;

const optional =
    <T>(guard: Guard<T>): Guard<T | undefined> =>
    (value): value is T | undefined =>
        value === undefined || guard(value);

const isHttpUrl = isUrlOf('http:', 'https:');
const isWebsocketUrl = isUrlOf('ws:', 'wss:');
const isRpcUrls = isNonEmptyListOf(isHttpUrl);
const isRequestTransport = isOneOf<RequestTransport>(['http', 'websocket', 'wallet']);
const isSubscriptionTransport = isOneOf<SubscriptionTransport>(['websocket', 'wallet']);
const isSolanaCluster = isOneOf(Object.keys(PUBLIC_SOLANA_CLUSTERS) as SolanaCluster[]);

/** Thrown by `createConnections` when settings are missing, malformed, or contradict each other; lists every one. */
export class ConnectionsOptionsError extends Error {
    constructor(readonly problems: string[]) {
        super(`createConnections options:\n${problems.join('\n')}`);
    }
}

/**
 * A value as it appears in a problem.
 *
 * @param value The value.
 * @returns Its text.
 */
const shown = (value: unknown): string => (typeof value === 'bigint' ? `${value.toString()}n` : (JSON.stringify(value) ?? String(value)));

/**
 * Checks the options `createConnections` is given, before anything opens,
 * and throws one error listing every problem. The Solana websocket's
 * `genesisHash` must be the Solana chain's own: its cluster's, or
 * `expectedGenesisHash`.
 *
 * @param options The options.
 * @throws {ConnectionsOptionsError} When any setting is missing, malformed, or contradicts another.
 */
export function checkConnectionsOptions(options: ConnectionsOptions): void {
    const problems: string[] = [];
    const expect = <T>(setting: string, value: unknown, guard: Guard<T>, expected: string) => {
        if (!guard(value)) problems.push(`${setting} must be ${expected}, got ${shown(value)}`);
    };
    const { ethereum, solana } = options;

    expect('ethereum.expectedChainId', ethereum.expectedChainId, isPositiveBigint, 'a bigint above 0');
    if (ethereum.http === undefined && ethereum.websocket === undefined && ethereum.wallet === undefined)
        problems.push('ethereum must have at least one of http, websocket and wallet, got none');
    expect('ethereum.http.rpcUrls', ethereum.http?.rpcUrls, optional(isRpcUrls), 'a list of at least one http(s) URL');
    if (ethereum.websocket !== undefined) {
        if (!Array.isArray(ethereum.websocket) || ethereum.websocket.length === 0)
            problems.push(`ethereum.websocket must be a list of at least one { url }, got ${shown(ethereum.websocket)}`);
        else
            ethereum.websocket.forEach((entry, index) =>
                expect(`ethereum.websocket[${index}].url`, entry?.url, isWebsocketUrl, 'a ws(s) URL')
            );
    }
    expect('ethereum.pollIntervalMs', ethereum.pollIntervalMs, optional(isPositiveNumber), 'a number above 0');
    expect('ethereum.order.calls', ethereum.order?.calls, optional(isListOf(isRequestTransport)), 'a list of http, websocket, wallet');
    expect('ethereum.order.logs', ethereum.order?.logs, optional(isListOf(isRequestTransport)), 'a list of http, websocket, wallet');
    expect(
        'ethereum.order.subscriptions',
        ethereum.order?.subscriptions,
        optional(isListOf(isSubscriptionTransport)),
        'a list of websocket, wallet'
    );

    const chainGenesisHash =
        'cluster' in solana
            ? isSolanaCluster(solana.cluster)
                ? PUBLIC_SOLANA_CLUSTERS[solana.cluster].genesisHash
                : undefined
            : solana.expectedGenesisHash;
    if ('cluster' in solana) {
        expect('solana.cluster', solana.cluster, isSolanaCluster, `one of ${Object.keys(PUBLIC_SOLANA_CLUSTERS).join(', ')}`);
        expect('solana.http.rpcUrls', solana.http?.rpcUrls, optional(isRpcUrls), 'a list of at least one http(s) URL');
    } else {
        expect('solana.expectedGenesisHash', solana.expectedGenesisHash, isText, 'a genesis hash');
        expect('solana.http.rpcUrls', solana.http?.rpcUrls, optional(isRpcUrls), 'a list of at least one http(s) URL');
        if (solana.http === undefined && solana.websocket === undefined)
            problems.push('solana must have at least one of http and websocket without a cluster, got none');
    }
    expect('solana.pollIntervalMs', solana.pollIntervalMs, optional(isPositiveNumber), 'a number above 0');
    const websockets = solana.websocket;
    if (websockets !== undefined) {
        if (!Array.isArray(websockets) || websockets.length === 0)
            problems.push(`solana.websocket must be a list of at least one { url, genesisHash }, got ${shown(websockets)}`);
        else
            websockets.forEach((websocket, index) => {
                const setting = `solana.websocket[${index}]`;
                expect(`${setting}.url`, websocket?.url, isWebsocketUrl, 'a ws(s) URL');
                expect(`${setting}.genesisHash`, websocket?.genesisHash, isText, 'the genesis hash of the chain the websocket is on');
                if (isText(websocket?.genesisHash) && chainGenesisHash !== undefined && websocket.genesisHash !== chainGenesisHash)
                    problems.push(`${setting}.genesisHash must be the Solana chain's, ${chainGenesisHash}, got ${websocket.genesisHash}`);
            });
    }

    expect('nori.websocket.url', options.nori?.websocket?.url, optional(isWebsocketUrl), 'a ws(s) URL');
    expect('healthChecks.intervalMs', options.healthChecks?.intervalMs, optional(isPositiveNumber), 'a number above 0');
    expect('healthChecks.timeoutMs', options.healthChecks?.timeoutMs, optional(isPositiveNumber), 'a number above 0');
    expect('requests.timeoutMs', options.requests?.timeoutMs, optional(isPositiveNumber), 'a number above 0');
    expect('retries.initialDelayMs', options.retries?.initialDelayMs, optional(isPositiveNumber), 'a number above 0');
    expect('retries.maxDelayMs', options.retries?.maxDelayMs, optional(isPositiveNumber), 'a number above 0');
    expect('retries.maxAttempts', options.retries?.maxAttempts, optional(isPositiveInteger), 'a whole number above 0');
    expect('network.probeUrls', options.network?.probeUrls, optional(isNonEmptyListOf(isHttpUrl)), 'a list of at least one http(s) URL');
    expect('network.probeIntervalMs', options.network?.probeIntervalMs, optional(isPositiveNumber), 'a number above 0');
    expect('network.probeTimeoutMs', options.network?.probeTimeoutMs, optional(isPositiveNumber), 'a number above 0');

    if (problems.length > 0) throw new ConnectionsOptionsError(problems);
}

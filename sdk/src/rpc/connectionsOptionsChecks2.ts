import { isKeyOf, isOneOf, isOptionalField, type ValidatorFn } from '../utils/validation/index.js';
import { PUBLIC_SOLANA_CLUSTERS } from './solana/transport/http2.js';
import { REQUEST_TRANSPORTS, SUBSCRIPTION_TRANSPORTS } from './connection/apiMethodTransportSupport2.js';
import { type ConnectionsOptions } from './openConnections2.js';

// The configuration is checked, not assumed: each check below proves its type from the value itself.
const isText: ValidatorFn<string> = (value): value is string => typeof value === 'string' && value !== '';
const isPositiveNumber: ValidatorFn<number> = (value): value is number =>
    typeof value === 'number' && Number.isFinite(value) && value > 0;
const isPositiveInteger: ValidatorFn<number> = (value): value is number => isPositiveNumber(value) && Number.isInteger(value);
const isPositiveBigint: ValidatorFn<bigint> = (value): value is bigint => typeof value === 'bigint' && value > 0n;

const isUrlOf =
    (...protocols: string[]): ValidatorFn<string> =>
    (value): value is string =>
        typeof value === 'string' && URL.canParse(value) && protocols.includes(new URL(value).protocol);

const isListOf =
    <T>(item: ValidatorFn<T>): ValidatorFn<T[]> =>
    (value): value is T[] =>
        Array.isArray(value) && value.every(item);

const isNonEmptyListOf =
    <T>(item: ValidatorFn<T>): ValidatorFn<T[]> =>
    (value): value is T[] =>
        isListOf(item)(value) && value.length > 0;

const isHttpUrl = isUrlOf('http:', 'https:');
const isWebsocketUrl = isUrlOf('ws:', 'wss:');
const isRpcUrls = isNonEmptyListOf(isHttpUrl);
const isRequestTransport = isOneOf(REQUEST_TRANSPORTS);
const isSubscriptionTransport = isOneOf(SUBSCRIPTION_TRANSPORTS);
const isSolanaCluster = isKeyOf(PUBLIC_SOLANA_CLUSTERS);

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
    const expect = <T>(setting: string, value: unknown, guard: ValidatorFn<T>, expected: string) => {
        if (!guard(value)) problems.push(`${setting} must be ${expected}, got ${shown(value)}`);
    };
    const { ethereum, solana } = options;

    expect('ethereum.expectedChainId', ethereum.expectedChainId, isPositiveBigint, 'a bigint above 0');
    if (ethereum.http === undefined && ethereum.websocket === undefined && ethereum.wallet === undefined)
        problems.push('ethereum must have at least one of http, websocket and wallet, got none');
    expect('ethereum.http.rpcUrls', ethereum.http?.rpcUrls, isOptionalField(isRpcUrls), 'a list of at least one http(s) URL');
    if (ethereum.websocket !== undefined) {
        if (!Array.isArray(ethereum.websocket) || ethereum.websocket.length === 0)
            problems.push(`ethereum.websocket must be a list of at least one { url }, got ${shown(ethereum.websocket)}`);
        else
            ethereum.websocket.forEach((entry, index) =>
                expect(`ethereum.websocket[${index}].url`, entry?.url, isWebsocketUrl, 'a ws(s) URL')
            );
    }
    const requestTransports = `a list of ${REQUEST_TRANSPORTS.join(', ')}`;
    expect('ethereum.order.calls', ethereum.order?.calls, isOptionalField(isListOf(isRequestTransport)), requestTransports);
    expect('ethereum.order.logs', ethereum.order?.logs, isOptionalField(isListOf(isRequestTransport)), requestTransports);
    expect(
        'ethereum.order.subscriptions',
        ethereum.order?.subscriptions,
        isOptionalField(isListOf(isSubscriptionTransport)),
        `a list of ${SUBSCRIPTION_TRANSPORTS.join(', ')}`
    );

    const chainGenesisHash =
        'cluster' in solana
            ? isSolanaCluster(solana.cluster)
                ? PUBLIC_SOLANA_CLUSTERS[solana.cluster].genesisHash
                : undefined
            : solana.expectedGenesisHash;
    if ('cluster' in solana) {
        expect('solana.cluster', solana.cluster, isSolanaCluster, `one of ${Object.keys(PUBLIC_SOLANA_CLUSTERS).join(', ')}`);
        expect('solana.http.rpcUrls', solana.http?.rpcUrls, isOptionalField(isRpcUrls), 'a list of at least one http(s) URL');
    } else {
        expect('solana.expectedGenesisHash', solana.expectedGenesisHash, isText, 'a genesis hash');
        expect('solana.http.rpcUrls', solana.http?.rpcUrls, isOptionalField(isRpcUrls), 'a list of at least one http(s) URL');
        if (solana.http === undefined && solana.websocket === undefined)
            problems.push('solana must have at least one of http and websocket without a cluster, got none');
    }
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

    expect('nori.websocket.url', options.nori?.websocket?.url, isOptionalField(isWebsocketUrl), 'a ws(s) URL');
    expect('healthChecks.intervalMs', options.healthChecks?.intervalMs, isOptionalField(isPositiveNumber), 'a number above 0');
    expect('healthChecks.timeoutMs', options.healthChecks?.timeoutMs, isOptionalField(isPositiveNumber), 'a number above 0');
    expect('requests.timeoutMs', options.requests?.timeoutMs, isOptionalField(isPositiveNumber), 'a number above 0');
    expect('retries.initialDelayMs', options.retries?.initialDelayMs, isOptionalField(isPositiveNumber), 'a number above 0');
    expect('retries.maxDelayMs', options.retries?.maxDelayMs, isOptionalField(isPositiveNumber), 'a number above 0');
    expect('retries.maxAttempts', options.retries?.maxAttempts, isOptionalField(isPositiveInteger), 'a whole number above 0');
    expect('network.probeUrls', options.network?.probeUrls, isOptionalField(isNonEmptyListOf(isHttpUrl)), 'a list of at least one http(s) URL');
    expect('network.probeIntervalMs', options.network?.probeIntervalMs, isOptionalField(isPositiveNumber), 'a number above 0');
    expect('network.probeTimeoutMs', options.network?.probeTimeoutMs, isOptionalField(isPositiveNumber), 'a number above 0');

    if (problems.length > 0) throw new ConnectionsOptionsError(problems);
}

import { type ConnectionsOptions } from '../../rpc/connection/connections.js';
import { checkConnectionsOptions, ConnectionsOptionsError } from '../../rpc/connection/connectionsOptionsChecks.js';
import { PUBLIC_SOLANA_CLUSTERS } from '../../rpc/solana/transport/http.js';

/** Options that pass: Ethereum over two http providers and a websocket, Solana's devnet with its public endpoints. */
const VALID: ConnectionsOptions = {
    ethereum: {
        expectedChainId: 11155111n,
        http: { rpcUrls: ['https://first.test', 'https://second.test'] },
        websocket: [{ url: 'wss://first.test' }, { url: 'wss://second.test' }],
        order: { calls: ['http', 'websocket'], logs: ['http'], subscriptions: ['websocket'] },
    },
    solana: { cluster: 'devnet' },
};

/**
 * The problems `checkConnectionsOptions` lists for `options`, or none.
 *
 * @param options The options, malformed as a caller might give them.
 * @returns Every problem.
 */
function problemsOf(options: unknown): string[] {
    try {
        checkConnectionsOptions(options as ConnectionsOptions);
        return [];
    } catch (error) {
        if (!(error instanceof ConnectionsOptionsError)) throw error;
        return error.problems;
    }
}

describe('createConnections options', () => {
    test('well-formed options pass, with lists of providers for each http and websocket transport', () => {
        expect(problemsOf(VALID)).toEqual([]);
        expect(
            problemsOf({
                ethereum: { expectedChainId: 1n, wallet: true },
                solana: {
                    expectedGenesisHash: 'local-genesis',
                    websocket: [
                        { url: 'ws://127.0.0.1:8900', genesisHash: 'local-genesis' },
                        { url: 'ws://127.0.0.1:8901', genesisHash: 'local-genesis' },
                    ],
                },
            })
        ).toEqual([]);
    });

    test('Ethereum needs at least one of http, websocket and wallet', () => {
        expect(problemsOf({ ...VALID, ethereum: { expectedChainId: 1n } })).toEqual([
            'ethereum must have at least one of http, websocket and wallet, got none',
        ]);
    });

    test('Ethereum http takes a list of at least one http(s) URL', () => {
        expect(problemsOf({ ...VALID, ethereum: { ...VALID.ethereum, http: { rpcUrls: [] } } })).toEqual([
            'ethereum.http.rpcUrls must be a list of at least one http(s) URL, got []',
        ]);
        expect(problemsOf({ ...VALID, ethereum: { ...VALID.ethereum, http: { rpcUrls: ['wss://not-http.test'] } } })).toHaveLength(1);
    });

    test('Ethereum http no longer takes a single rpcUrl', () => {
        expect(problemsOf({ ...VALID, ethereum: { ...VALID.ethereum, http: { rpcUrl: 'https://only.test' } } })).toEqual([
            'ethereum.http.rpcUrls must be a list of at least one http(s) URL, got undefined',
        ]);
    });

    test('the Ethereum websocket takes a list of at least one entry, each with a ws(s) URL, named by its place in the list', () => {
        expect(problemsOf({ ...VALID, ethereum: { ...VALID.ethereum, websocket: [] } })).toEqual([
            'ethereum.websocket must be a list of at least one { url }, got []',
        ]);
        expect(
            problemsOf({ ...VALID, ethereum: { ...VALID.ethereum, websocket: [{ url: 'wss://fine.test' }, { url: 'https://not-ws.test' }] } })
        ).toEqual(['ethereum.websocket[1].url must be a ws(s) URL, got "https://not-ws.test"']);
        expect(problemsOf({ ...VALID, ethereum: { ...VALID.ethereum, websocket: { url: 'wss://single.test' } } })).toHaveLength(1);
    });

    test('without a cluster, Solana needs at least one of http and websocket', () => {
        expect(problemsOf({ ...VALID, solana: { expectedGenesisHash: 'local-genesis' } })).toEqual([
            'solana must have at least one of http and websocket without a cluster, got none',
        ]);
    });

    test('every Solana websocket must be on the Solana chain: its genesis hash is the cluster\'s, or the expected one', () => {
        const devnetHash = PUBLIC_SOLANA_CLUSTERS.devnet.genesisHash;
        expect(
            problemsOf({
                ...VALID,
                solana: {
                    cluster: 'devnet',
                    websocket: [
                        { url: 'wss://devnet-one.test', genesisHash: devnetHash },
                        { url: 'wss://mainnet.test', genesisHash: 'another-chain' },
                    ],
                },
            })
        ).toEqual([`solana.websocket[1].genesisHash must be the Solana chain's, ${devnetHash}, got another-chain`]);
        expect(
            problemsOf({
                ...VALID,
                solana: { expectedGenesisHash: 'local-genesis', websocket: [{ url: 'ws://127.0.0.1:8900', genesisHash: 'other' }] },
            })
        ).toEqual(["solana.websocket[0].genesisHash must be the Solana chain's, local-genesis, got other"]);
    });

    test('the Solana websocket takes a list: a single entry is a problem', () => {
        expect(
            problemsOf({
                ...VALID,
                solana: { cluster: 'devnet', websocket: { url: 'wss://devnet.test', genesisHash: PUBLIC_SOLANA_CLUSTERS.devnet.genesisHash } },
            })
        ).toHaveLength(1);
    });

    test('every problem is listed at once, in one error', () => {
        const problems = problemsOf({
            ethereum: { expectedChainId: 0n, http: { rpcUrls: [] }, pollIntervalMs: 0 },
            solana: { cluster: 'nowhere', pollIntervalMs: -5 },
            retries: { maxAttempts: 1.5 },
            healthChecks: { intervalMs: -1 },
        });
        expect(problems).toEqual([
            'ethereum.expectedChainId must be a bigint above 0, got 0n',
            'ethereum.http.rpcUrls must be a list of at least one http(s) URL, got []',
            'ethereum.pollIntervalMs must be a number above 0, got 0',
            `solana.cluster must be one of ${Object.keys(PUBLIC_SOLANA_CLUSTERS).join(', ')}, got "nowhere"`,
            'solana.pollIntervalMs must be a number above 0, got -5',
            'healthChecks.intervalMs must be a number above 0, got -1',
            'retries.maxAttempts must be a whole number above 0, got 1.5',
        ]);
    });

    test('the error says which options are wrong in its message', () => {
        expect(() => checkConnectionsOptions({ ...VALID, ethereum: { expectedChainId: 1n } } as ConnectionsOptions)).toThrow(
            /createConnections options:\nethereum must have at least one of http, websocket and wallet/
        );
    });
});

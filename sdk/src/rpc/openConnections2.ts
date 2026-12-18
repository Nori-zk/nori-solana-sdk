import { connectionsEnvironment, type ConnectionsSettings, createConnections as createConnectorConnections } from './connection/connections2.js';
import { checkConnectionsOptions } from './connectionsOptionsChecks2.js';
import { type EthereumOptions, openEthereumConnector } from './eth/ethereumConnector2.js';
import { noriConnector, type NoriConnectorOptions } from './nori/noriConnector2.js';
import { openSolanaConnector, type SolanaOptions } from './solana/solanaConnector2.js';

/**
 * Options for `createConnections`: which transports the app has on Ethereum and Solana, Nori's websocket, and
 * settings for all of them.
 */
export interface ConnectionsOptions extends ConnectionsSettings {
    ethereum: EthereumOptions;
    solana: SolanaOptions;
    /** Nori's websocket (default: `DEFAULT_NORI_WEBSOCKET_URL`, when left out). */
    nori?: NoriConnectorOptions;
}

/**
 * Opens every transport the app names, each with its machine, all following one network machine: Ethereum's http,
 * websocket and wallet as configured; Solana's http and websocket (the cluster's public ones by default) and wallet;
 * Nori's websocket. Health checks and retries are set once for all of them. Each connector is the literal's member
 * under its name, so the connections' type is every connector the app has and nothing else. `createConnections`
 * opens one of these per set of options and shares it.
 *
 * @param options The transports and their settings.
 * @returns `ethereum`, `solana`, `nori`, `network`, and `stop()` for everything.
 */
export function openConnections(options: ConnectionsOptions) {
    const environment = connectionsEnvironment(options);
    return createConnectorConnections(environment, {
        ethereum: openEthereumConnector(options.ethereum, environment),
        solana: openSolanaConnector(options.solana, environment),
        nori: noriConnector(options.nori ?? {}, environment),
    });
}

/** Everything `openConnections` opens: Ethereum, Solana and Nori, each typed as its module made it, the network, and `stop()`. */
export type OpenConnections = ReturnType<typeof openConnections>;

/** An open set of connections, and how many callers hold it. */
interface HeldConnections {
    connections: OpenConnections;
    holders: number;
}

/** Each open set of connections, by its options' key. */
const openByKey = new Map<string, HeldConnections>();

/** An id per function or event target in the options (the WebSocket constructor, `walletEvents`), so different ones give different keys. */
const objectIds = new WeakMap<object, number>();
let nextObjectId = 0;

/**
 * The key of a set of options: the same options give the same key.
 *
 * @param options The options.
 * @returns The key.
 */
const keyOf = (options: ConnectionsOptions): string =>
    JSON.stringify(options, (_key, value: unknown) => {
        if (typeof value === 'bigint') return `${value.toString()}n`;
        // A function or an event target is told apart by which one it is, not by its JSON.
        if (typeof value === 'function' || value instanceof EventTarget) {
            let id = objectIds.get(value);
            if (id === undefined) {
                id = nextObjectId++;
                objectIds.set(value, id);
            }
            return `object#${id.toString()}`;
        }
        return value;
    });

/**
 * The app's connections for `options`: one set per set of options, shared
 * by every caller. Every call with the same options gets the same
 * transports, machines and Nori websocket, so nothing opens a second
 * socket; each socket can land on a different one of Nori's websocket
 * servers, whose cached state can differ. The set opens on the first call
 * and stops once every caller has called its own `stop()`.
 *
 * @param options The transports and their settings.
 * @returns `ethereum`, `solana`, `nori`, `network`, and this caller's `stop()`.
 * @throws {ConnectionsOptionsError} When any setting is missing, malformed, or contradicts another.
 */
export function createConnections(options: ConnectionsOptions): OpenConnections {
    checkConnectionsOptions(options);
    const key = keyOf(options);
    const held = openByKey.get(key) ?? { connections: openConnections(options), holders: 0 };
    openByKey.set(key, held);
    held.holders++;
    let released = false;
    return {
        ...held.connections,
        stop: () => {
            if (released) return;
            released = true;
            held.holders--;
            if (held.holders > 0) return;
            openByKey.delete(key);
            held.connections.stop();
        },
    };
}

/** Everything `createConnections` gives a caller. */
export type Connections = OpenConnections;

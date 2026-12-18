import { type EdgeDef, type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import { type Observable } from 'rxjs';
import { type ConnectionNodes } from '../connection.impl2.js';
import { type ConnectionProbeMachine } from '../probe/connectionProbe.impl2.js';

/**
 * Every transport the connections are built from: http, the websockets and the wallet. Its raw client is what it
 * speaks itself; its client is what its module builds over the raw client, what its reads are given. Its owner ends it
 * with `stop()`, which stops the machines it runs and closes what it holds open.
 *
 * @template TRawClient What the transport speaks itself.
 * @template TClient What its module builds over its raw client.
 */
export interface Transport<TRawClient, TClient> {
    /**
     * Its raw client, for the tenant machine, whenever the transport can take requests: what the transport speaks
     * itself, which its own client and its connector's subscriptions are built on.
     *
     * Do not read or subscribe through it. Reads go through the connector, which waits for a connection that can
     * serve them, falls back to the next transport when a request never reaches the node, and gives the read machine
     * its waits, failures and retries. Subscriptions go through the connector's changes and the transport's pool,
     * which gives each one a seat. The raw client does none of that. It stays typed and can be used if a caller must,
     * but anything sent through it directly works against the abstraction: a read gets no fallback and no wait for a
     * connection, and a subscription sent as a request has no seat in the pool.
     */
    rawClient$(tenantMachine: RunningMachine): Observable<TRawClient>;
    /** Its client over its raw client, for the tenant machine, each time the connection serves. */
    client$(tenantMachine: RunningMachine): Observable<TClient>;
    stop(): void;
}

/**
 * A transport of one chain: the chain the configuration expects it to serve, which its connection checks it against.
 *
 * @template TChain The expected chain, as the configuration gives it.
 */
export interface TransportOnChain<TChain extends string | bigint> {
    expectedChain: TChain;
}

/**
 * A connection that runs from the start, with its probe. `connection` is its running connection machine, whose node
 * says whether it serves, and `connectionProbe` is its running probe, whose checks show what it found.
 *
 * @template TConnectionNodes The nodes of the connection's own graph, which include every connection's nodes.
 * @template TConnectionEdges The edges of the connection's own graph.
 * @template TConnection The running connection machine, with whatever its factory adds to it.
 */
export interface TransportWithConnection<
    TConnectionNodes extends ConnectionNodes,
    TConnectionEdges extends Record<string, EdgeDef<TConnectionNodes>>,
    TConnection extends RunningMachineSet<TConnectionNodes, TConnectionEdges>,
> {
    connection: TConnection;
    connectionProbe: ConnectionProbeMachine;
}

/** A socket a transport holds open. It is the one thing that closes, with `complete()`. */
export interface Socket {
    complete(): void;
}

/** A socket held open, which closes when its transport stops. */
export interface TransportWithSocket<TSocket extends Socket> {
    socket: TSocket;
}

/** A connection that carries its own probe, as each connection a wallet runs does. */
export interface ProbedConnection<
    TConnectionNodes extends ConnectionNodes,
    TConnectionEdges extends Record<string, EdgeDef<TConnectionNodes>>,
> extends RunningMachineSet<TConnectionNodes, TConnectionEdges> {
    connectionProbe: ConnectionProbeMachine;
}

/** A connection that runs once one is chosen, each connection with its own probe. */
export interface TransportWithChosenConnection<
    TConnectionNodes extends ConnectionNodes,
    TConnectionEdges extends Record<string, EdgeDef<TConnectionNodes>>,
    TConnection extends ProbedConnection<TConnectionNodes, TConnectionEdges>,
> {
    connection$: Observable<TConnection>;
}

/** Http: a transport with a connection and its probe. It holds nothing open. */
export interface HttpTransport<
    TConnectionNodes extends ConnectionNodes,
    TConnectionEdges extends Record<string, EdgeDef<TConnectionNodes>>,
    TConnection extends RunningMachineSet<TConnectionNodes, TConnectionEdges>,
    TRawClient,
    TClient,
> extends Transport<TRawClient, TClient>,
        TransportWithConnection<TConnectionNodes, TConnectionEdges, TConnection> {}

/** A websocket: a transport with a connection and its probe, and the socket it holds open. */
export interface WebsocketTransport<
    TConnectionNodes extends ConnectionNodes,
    TConnectionEdges extends Record<string, EdgeDef<TConnectionNodes>>,
    TConnection extends RunningMachineSet<TConnectionNodes, TConnectionEdges>,
    TSocket extends Socket,
    TRawClient,
    TClient,
> extends Transport<TRawClient, TClient>,
        TransportWithConnection<TConnectionNodes, TConnectionEdges, TConnection>,
        TransportWithSocket<TSocket> {}

/** A wallet: a transport with its connection, once one is chosen. */
export interface WalletTransport<
    TConnectionNodes extends ConnectionNodes,
    TConnectionEdges extends Record<string, EdgeDef<TConnectionNodes>>,
    TConnection extends ProbedConnection<TConnectionNodes, TConnectionEdges>,
    TRawClient,
    TClient,
> extends Transport<TRawClient, TClient>,
        TransportWithChosenConnection<TConnectionNodes, TConnectionEdges, TConnection> {}

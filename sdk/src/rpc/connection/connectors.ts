import { type EdgeDef, type RunningMachineSet } from '@yaw-rx/ystate';
import { type Observable } from 'rxjs';

// =====================================================================================================
// The core's contracts. The core knows no chain, API or implementation: it defines what each part must be, and every
// generic below is bounded by one of these definitions. A module supplies its own concrete types, which are checked
// against these bounds where the module is written, and carried up unchanged to whatever uses them.
//
// A bound is ystate's own `RunningMachineSet` wherever any machine of that kind will do. The concrete machine is kept
// in its own type parameter, so nothing is widened to the bound.
// =====================================================================================================

/** A connection's data while it connects: how many checks in a row have failed. */
export interface ConnectingNodeData {
    failedChecks: number;
}

/** A connection's data while it serves: the URL it serves from, and when that was last checked. */
export interface ReadyNodeData {
    url: string;
    checkedAt: number;
}

/** A connection's data while it waits to connect again: the URL that failed, how many checks failed, and why. */
export interface WaitingToRetryNodeData {
    url: string;
    failedChecks: number;
    error: string;
}

/** The nodes every connection's graph has, whatever else its graph has. While offline a connection holds no data. */
export interface ConnectionShapeNodes {
    connecting: ConnectingNodeData;
    ready: ReadyNodeData;
    waitingToRetry: WaitingToRetryNodeData;
    offline: Record<never, never>;
}

/** What one check of a probe comes back with: whether it passed. */
export interface ProbeCheckOutcome {
    passed: boolean;
}

/** A probe: a running machine that checks whether what it watches can serve, and can be asked to check now. */
export interface ConnectionProbe<TCheckOutcome extends ProbeCheckOutcome> extends RunningMachineSet {
    checkNow(): Observable<TCheckOutcome>;
}

/** A socket a transport holds open. It is the one thing that closes, with `complete()`. */
export interface Socket {
    complete(): void;
}

/** A connection that carries its own probe, as each connection a wallet runs does. */
export interface ProbedConnection<
    TConnectionNodes extends ConnectionShapeNodes,
    TConnectionProbe extends ConnectionProbe<ProbeCheckOutcome>,
> extends RunningMachineSet<TConnectionNodes, Record<string, EdgeDef<TConnectionNodes>>> {
    connectionProbe: TConnectionProbe;
}

// =====================================================================================================
// Transports: one mixin per thing a transport method can have.
// =====================================================================================================

/** Every transport. Its owner ends it with `stop()`, which stops the machines it runs and closes what it holds open. */
export interface Transport {
    stop(): void;
}

/**
 * A transport whose connection runs from the start, with its probe. The connection runs over its own graph, which has
 * the connection shape's nodes.
 */
export interface TransportWithConnection<
    TConnectionNodes extends ConnectionShapeNodes,
    TConnection extends RunningMachineSet<TConnectionNodes, Record<string, EdgeDef<TConnectionNodes>>>,
    TConnectionProbe extends ConnectionProbe<ProbeCheckOutcome>,
> extends Transport {
    connection: TConnection;
    connectionProbe: TConnectionProbe;
}

/** A transport that holds a socket open, and closes it when it stops. */
export interface TransportWithSocket<TSocket extends Socket> extends Transport {
    socket: TSocket;
}

/** A transport whose connection runs once one is chosen, each connection with its own probe. */
export interface TransportWithChosenConnection<
    TConnectionNodes extends ConnectionShapeNodes,
    TConnectionProbe extends ConnectionProbe<ProbeCheckOutcome>,
    TConnection extends ProbedConnection<TConnectionNodes, TConnectionProbe>,
> extends Transport {
    connection$: Observable<TConnection>;
}

/** Http: a connection and its probe. It holds nothing open. */
export interface HttpTransport<
    TConnectionNodes extends ConnectionShapeNodes,
    TConnection extends RunningMachineSet<TConnectionNodes, Record<string, EdgeDef<TConnectionNodes>>>,
    TConnectionProbe extends ConnectionProbe<ProbeCheckOutcome>,
> extends TransportWithConnection<TConnectionNodes, TConnection, TConnectionProbe> {}

/** A websocket: a connection and its probe, and the socket it holds open. */
export interface WebsocketTransport<
    TConnectionNodes extends ConnectionShapeNodes,
    TConnection extends RunningMachineSet<TConnectionNodes, Record<string, EdgeDef<TConnectionNodes>>>,
    TConnectionProbe extends ConnectionProbe<ProbeCheckOutcome>,
    TSocket extends Socket,
> extends TransportWithConnection<TConnectionNodes, TConnection, TConnectionProbe>,
        TransportWithSocket<TSocket> {}

/** A wallet: its connection, once one is chosen. */
export interface WalletTransport<
    TConnectionNodes extends ConnectionShapeNodes,
    TConnectionProbe extends ConnectionProbe<ProbeCheckOutcome>,
    TConnection extends ProbedConnection<TConnectionNodes, TConnectionProbe>,
> extends TransportWithChosenConnection<TConnectionNodes, TConnectionProbe, TConnection> {}

/** Only these transports, in this order. */
export interface OnlyTransports<TTransportName extends string> {
    only: TTransportName[];
}

/** These transports first, in this order, then the rest in the configurer's order. */
export interface PreferredTransports<TTransportName extends string> {
    prefer: TTransportName[];
}

/** A choice of transports that names only the transports a connector was configured with, or any of them. */
export type ConfiguredTransportChoice<TTransportName extends string> =
    | OnlyTransports<TTransportName>
    | PreferredTransports<TTransportName>
    | 'any';

// =====================================================================================================
// Connectors: one per chain or API, made of the mixins it has.
// =====================================================================================================

/** Every connector. Its owner ends it with `stop()`, which stops each of its transports and the machines it runs. */
export interface Connector {
    stop(): void;
}

/** A connector with a clock: its one running clock machine, which says where its chain is with no request. */
export interface ConnectorWithClock<TClock extends RunningMachineSet> extends Connector {
    clock$: Observable<TClock>;
}

/**
 * A connector with changes. Each call of `changes` starts one running machine for one watch, which its caller owns
 * and stops. The module's call signatures give each watch its own types.
 */
export interface ConnectorWithChanges<TChanges extends (...watch: never[]) => RunningMachineSet> extends Connector {
    changes: TChanges;
}

// =====================================================================================================
// Modules and the connections: the connections start with what every connector shares, and grow by one connector
// for each module added.
// =====================================================================================================

/** What every connector shares: the probe that says whether the device can reach the internet. */
export interface SharedConnections<TNetworkConnectionProbe extends ConnectionProbe<ProbeCheckOutcome>> {
    networkConnectionProbe: TNetworkConnectionProbe;
}

/** A connector module: it opens one connector over what the connections share. */
export interface ConnectorModule<
    TShared extends SharedConnections<ConnectionProbe<ProbeCheckOutcome>>,
    TConnector extends Connector,
> {
    open: (shared: TShared) => TConnector;
}

/** The connectors with one more, under its name. */
export type ConnectorsWith<
    TConnectors extends Record<string, Connector>,
    TConnectorName extends string,
    TConnector extends Connector,
> = {
    [TKey in keyof TConnectors | TConnectorName]: TKey extends TConnectorName
        ? TConnector
        : TKey extends keyof TConnectors
          ? TConnectors[TKey]
          : never;
};

/**
 * The connections: each connector under the name it was added with, `addModule` to add another, and `stop()`, which
 * stops every connector. Adding a module gives connections whose type has that connector too, so an implementor
 * reaches exactly the connectors the app added, each typed as its module made it. A module must take what these
 * connections share.
 */
export type Connections<
    TShared extends SharedConnections<ConnectionProbe<ProbeCheckOutcome>>,
    TConnectors extends Record<string, Connector>,
> = {
    [TKey in keyof TConnectors | 'addModule' | 'stop']: TKey extends keyof TConnectors
        ? TConnectors[TKey]
        : TKey extends 'addModule'
          ? <TConnectorName extends string, TConnector extends Connector>(
                connectorName: TConnectorName,
                module: ConnectorModule<TShared, TConnector>
            ) => Connections<TShared, ConnectorsWith<TConnectors, TConnectorName, TConnector>>
          : () => void;
};

import { type RunningMachine } from '@yaw-rx/ystate';
import { catchError, defer, distinctUntilChanged, map, type Observable, type ObservedValueOf, of } from 'rxjs';
import {
    type ApiMethodTransportSupport,
    type ConfiguredTransports,
    providedTransportsFor,
} from '../connection/apiMethodTransportSupport2.js';
import {
    type ConnectorEnvironment,
    type ConnectorTransports,
    type ConnectorWithReads,
    type ConnectorWithTransports,
    releasedAsTheChannelMovedOn,
    runInOrder$,
    usableInOrder$,
} from '../connection/connections2.js';
import { type WebSocketConnectionState } from '../connection/transport/websocket/websocketConnection2.js';
import { type NoriBridgeInfraTransitions, startNoriBridgeInfraTransitions } from './noriBridgeInfraTransitions.impl2.js';
import { type NoriTopics, noriWebsocket, type NoriWebsocket } from './noriWebsocket2.js';
import { type Arrived, arrived } from './state2.js';
import { bridgeStateTopic$, ethStateTopic$ } from './topics2.js';

/** What the app gives the Nori connector: its websocket's URL (default: `DEFAULT_NORI_WEBSOCKET_URL`, when left out). */
export interface NoriConnectorOptions {
    websocket?: { url?: string };
}

/** The kind of request Nori's reads have: its topics. */
export type NoriReadKind = 'topics';

/** The client a read of each of Nori's kinds is given: its topics. */
export interface NoriReadClients {
    topics: NoriTopics;
}

/** The transports the Nori connector has: its websocket. */
export interface NoriTransportSlots {
    websocket: NoriWebsocket;
}

/** The nodes Nori's websocket serves requests in, as nodes of its graph. */
const SERVING_NODES: readonly WebSocketConnectionState['node'][] = ['ready', 'overwhelmed'];

/** Nori's connector: its websocket, its reads of its topics, its pipeline's transitions, and its topics. */
export interface NoriConnector extends ConnectorWithReads<NoriReadKind, NoriReadClients, 'websocket'>, ConnectorWithTransports<NoriTransportSlots> {
    /** The pipeline's transitions and the stage it is at, kept following until `stop()`. */
    transitions: NoriBridgeInfraTransitions;
    /** The bridge's state (`state.bridge`), stamped as it arrives. */
    bridgeState$: Observable<Arrived<ObservedValueOf<ReturnType<typeof bridgeStateTopic$>>>>;
    /** Ethereum's finalized block and slot (`state.eth`), stamped as they arrive. */
    finality$: Observable<Arrived<ObservedValueOf<ReturnType<typeof ethStateTopic$>>>>;
}

/**
 * Opens Nori's connector: its websocket, and everything read from it, started once here and shared: one socket, so
 * one server's view, for the whole app.
 *
 * @param options The websocket's URL.
 * @param environment What every connector shares.
 * @returns The connector: its websocket, its reads of its topics (`read$`, `readable$`), transitions and topics, its
 *   websocket's probe (`connectionProbes$`), which joins the network's, and `stop()`, which stops following the
 *   transitions and closes the websocket.
 */
export function noriConnector(options: NoriConnectorOptions, environment: ConnectorEnvironment): NoriConnector {
    const { network, networkConnectionProbe, websocketSettings } = environment;
    const noriWs = noriWebsocket({ ...websocketSettings, url: options.websocket?.url }, network, networkConnectionProbe);
    const transitions = startNoriBridgeInfraTransitions(noriWs);
    // Nori's topics go only through its websocket.
    const configuredTransports: ConfiguredTransports<'nori', NoriReadKind, 'websocket'> = {
        connector: 'nori',
        order: { topics: ['websocket'] },
        orderIsTheConfigurers: false,
        provided: { websocket: true },
    };
    const noriTransports: ConnectorTransports<'nori', 'websocket', NoriTopics, WebSocketConnectionState> = {
        connector: 'nori',
        state$: () => noriWs.connection.state$,
        servingNodes: SERVING_NODES,
        // The client of the websocket for a tenant machine, each time it serves.
        client$: (_transport, tenantMachine) => noriWs.client$(tenantMachine),
        neverReachedNode: releasedAsTheChannelMovedOn,
    };
    return {
        transports: { websocket: noriWs },
        read$: <TKind extends NoriReadKind, T>(
            kind: TKind,
            tenantMachine: RunningMachine,
            read: (client: NoriReadClients[TKind]) => Observable<T>,
            support: ApiMethodTransportSupport<NoriReadKind, 'websocket'>
        ): Observable<T> => runInOrder$(noriTransports, () => providedTransportsFor(support, configuredTransports, kind), tenantMachine, read),
        readable$: (kind: NoriReadKind, whileConnecting: boolean, support: ApiMethodTransportSupport<NoriReadKind, 'websocket'>): Observable<boolean> =>
            defer(() =>
                usableInOrder$(providedTransportsFor(support, configuredTransports, kind), noriTransports.state$, SERVING_NODES, whileConnecting)
            ).pipe(
                map((usable) => usable.length > 0),
                // A support the configuration cannot serve was refused when its API method was constructed.
                catchError(() => of(false)),
                distinctUntilChanged()
            ),
        transitions,
        bridgeState$: arrived(bridgeStateTopic$(noriWs)),
        finality$: arrived(ethStateTopic$(noriWs)),
        connectionProbes$: of([noriWs.connectionProbe]),
        stop: () => {
            transitions.stop();
            noriWs.stop();
        },
    } satisfies NoriConnector;
}

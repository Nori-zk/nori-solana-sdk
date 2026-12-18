import { type RunningNode } from '@yaw-rx/ystate/selectors';
import { type RequestTransport } from './apiMethodTransportSupport2.js';

/** A transport, by connector and kind, as the connections name it: `<connector>.<transport>`. */
export type TransportName<TConnectorName extends string, TTransport extends RequestTransport> = `${TConnectorName}.${TTransport}`;

/** A configured transport tried for a request: the node its machine was at. */
export interface ConfiguredTransportState<TTransportName extends string> {
    transport: TTransportName;
    state: RunningNode;
}

/** A configured transport that served, but the request sent through it got no response: that request's error. */
export interface NoResponseTransportState<TTransportName extends string> extends ConfiguredTransportState<TTransportName> {
    noResponse: string;
}

/** A transport the app did not configure, tried for a request: it has no machine (`notConfigured`). */
export interface NotConfiguredTransportState<TTransportName extends string> {
    transport: TTransportName;
    notConfigured: true;
}

/**
 * A transport tried for a request, and why it did not serve it. A configured
 * transport has a machine: the node it was at, and, when it served but the
 * request sent through it got no response, that request's error
 * (`noResponse`). A transport the app did not configure has no machine
 * (`notConfigured`).
 */
export type TransportState<TTransportName extends string> =
    | ConfiguredTransportState<TTransportName>
    | NoResponseTransportState<TTransportName>
    | NotConfiguredTransportState<TTransportName>;

/**
 * Thrown when no transport that could serve a request is ready; carries
 * every transport tried and why it did not serve it.
 */
export class ConnectionNotReadyError<TTransportName extends string> extends Error {
    constructor(readonly notReady: TransportState<TTransportName>[]) {
        super(
            notReady.length === 0
                ? 'No transport is configured for this request.'
                : `No transport is ready: ${notReady
                      .map((tried) =>
                          'notConfigured' in tried
                              ? `${tried.transport} is not configured`
                              : 'noResponse' in tried
                                ? `${tried.transport} is ${tried.state.node} but got no response: ${tried.noResponse}`
                                : `${tried.transport} is ${tried.state.node}`
                      )
                      .join(', ')}.`
        );
        this.name = 'ConnectionNotReadyError';
    }
}

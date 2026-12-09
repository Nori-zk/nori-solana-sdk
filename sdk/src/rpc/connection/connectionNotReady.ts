import { type RunningNode } from '@yaw-rx/ystate/selectors';

/** A transport, by chain and kind. */
export type TransportName =
    | 'ethereum.http'
    | 'ethereum.websocket'
    | 'ethereum.wallet'
    | 'solana.http'
    | 'solana.websocket'
    | 'solana.wallet'
    | 'nori.websocket';

/**
 * A transport tried for a request, and why it did not serve it. A configured
 * transport has a machine: the node it was at, and, when it served but the
 * request sent through it got no response, that request's error
 * (`noResponse`). A transport the app did not configure has no machine
 * (`notConfigured`).
 */
export type TransportState =
    | { transport: TransportName; state: RunningNode; noResponse?: string }
    | { transport: TransportName; notConfigured: true };

/**
 * Thrown when no transport that could serve a request is ready; carries
 * every transport tried and why it did not serve it.
 */
export class ConnectionNotReadyError extends Error {
    constructor(readonly notReady: TransportState[]) {
        super(
            notReady.length === 0
                ? 'No transport is configured for this request.'
                : `No transport is ready: ${notReady
                      .map((tried) =>
                          'notConfigured' in tried
                              ? `${tried.transport} is not configured`
                              : tried.noResponse === undefined
                                ? `${tried.transport} is ${tried.state.node}`
                                : `${tried.transport} is ${tried.state.node} but got no response: ${tried.noResponse}`
                      )
                      .join(', ')}.`
        );
        this.name = 'ConnectionNotReadyError';
    }
}

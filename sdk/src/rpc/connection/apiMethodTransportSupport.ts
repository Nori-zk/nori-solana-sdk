import { type RequestTransport } from './connections.js';

/**
 * The transports an API method supports: only the ones it lists, the ones it
 * lists first and then the rest in the configurer's order, or any transport
 * in the configurer's order.
 */
export type ApiMethodTransportSupport = { only: RequestTransport[] } | { prefer: RequestTransport[] } | 'any';

/** Thrown on construction of an API method when it supports none of the transports in the configurer's order. */
export class NoSupportedTransportInConfigurersOrderError extends Error {
    constructor(
        readonly support: ApiMethodTransportSupport,
        readonly configurersOrder: RequestTransport[]
    ) {
        super(
            `The API method supports ${JSON.stringify(support)}, and none of the configured order ${JSON.stringify(configurersOrder)}.`
        );
        this.name = 'NoSupportedTransportInConfigurersOrderError';
    }
}

/** Thrown on construction of an API method when none of the supported transports in the configurer's order was provided. */
export class TransportsNotProvidedError extends Error {
    constructor(
        readonly support: ApiMethodTransportSupport,
        readonly supported: RequestTransport[]
    ) {
        super(
            `The API method supports ${JSON.stringify(supported)} in the configured order, and none of them was provided.`
        );
        this.name = 'TransportsNotProvidedError';
    }
}

/**
 * The transports in the configurer's order for one kind of request that the API method supports, its preferred ones first.
 *
 * @param support The API method's transport support.
 * @param configurersOrder The configurer's order for one kind of request.
 * @returns The supported transports, in order.
 */
export function supportedTransportsInConfigurersOrder(
    support: ApiMethodTransportSupport,
    configurersOrder: RequestTransport[]
): RequestTransport[] {
    if (support === 'any') return configurersOrder;
    if ('only' in support) return configurersOrder.filter((t) => support.only.includes(t));
    const preferred = support.prefer.filter((t) => configurersOrder.includes(t));
    return [...preferred, ...configurersOrder.filter((t) => !preferred.includes(t))];
}

/**
 * On construction of an API method: the supported transports in the configurer's order that were provided.
 *
 * @param support The API method's transport support.
 * @param configurersOrder The configurer's order for one kind of request.
 * @param provided Which transports were provided.
 * @returns The supported transports that were provided, in order.
 * @throws NoSupportedTransportInConfigurersOrderError When the API method supports none of the transports in the configurer's order.
 * @throws TransportsNotProvidedError When none of the supported transports in the configurer's order was provided.
 */
export function providedSupportedTransportsInConfigurersOrder(
    support: ApiMethodTransportSupport,
    configurersOrder: RequestTransport[],
    provided: Record<RequestTransport, boolean>
): RequestTransport[] {
    const supported = supportedTransportsInConfigurersOrder(support, configurersOrder);
    if (supported.length === 0) throw new NoSupportedTransportInConfigurersOrderError(support, configurersOrder);
    const usable = supported.filter((t) => provided[t]);
    if (usable.length === 0) throw new TransportsNotProvidedError(support, supported);
    return usable;
}

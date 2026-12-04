import { type SeatPriority } from './transport/websocket/seatPool.js';

/** A transport a request can go through: http, the websocket or the wallet. */
export type RequestTransport = 'http' | 'websocket' | 'wallet';

/** A transport that serves subscriptions: the websocket or the wallet. */
export type SubscriptionTransport = 'websocket' | 'wallet';

/** The order Ethereum's transports are tried in, per kind of request; the configurer's. */
export interface EthereumOrder {
    calls?: RequestTransport[];
    logs?: RequestTransport[];
    subscriptions?: SubscriptionTransport[];
}

/** A kind of request a configurer's order is given for. */
export type RequestKind = keyof EthereumOrder;

/**
 * The transports an API method supports: only the ones it lists, the ones it
 * lists first and then the rest in the configurer's order, or any transport
 * in the configurer's order.
 */
export type ApiMethodTransportSupport = { only: RequestTransport[] } | { prefer: RequestTransport[] } | 'any';

/**
 * Which of a chain's transports were provided: `true` for one the app
 * configured, `false` for one the chain can have but the app did not
 * configure. A transport the chain cannot have for requests (the Solana
 * wallet, which only signs) is left out.
 */
export type ProvidedTransports = Partial<Record<RequestTransport, boolean>>;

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

/** Thrown on construction of an API method when its transport support prefers a transport the app did not provide. */
export class PreferredTransportNotProvidedError extends Error {
    constructor(
        readonly support: ApiMethodTransportSupport,
        readonly notProvided: RequestTransport[]
    ) {
        super(`The API method prefers ${JSON.stringify(notProvided)}, which ${notProvided.length === 1 ? 'was' : 'were'} not provided.`);
        this.name = 'PreferredTransportNotProvidedError';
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
 * The transports a `prefer` support names that the chain can have but the app did not provide.
 *
 * @param support The API method's transport support.
 * @param provided Which transports were provided.
 * @returns The preferred transports not provided.
 */
const preferredNotProvided = (support: ApiMethodTransportSupport, provided: ProvidedTransports): RequestTransport[] =>
    support !== 'any' && 'prefer' in support ? support.prefer.filter((t) => provided[t] === false) : [];

/**
 * On construction of an API method: the supported transports in the configurer's order that were provided.
 *
 * @param support The API method's transport support.
 * @param configurersOrder The configurer's order for one kind of request.
 * @param provided Which transports were provided.
 * @returns The supported transports that were provided, in order.
 * @throws PreferredTransportNotProvidedError When the API method prefers a transport that was not provided.
 * @throws NoSupportedTransportInConfigurersOrderError When the API method supports none of the transports in the configurer's order.
 * @throws TransportsNotProvidedError When none of the supported transports in the configurer's order was provided.
 */
export function providedSupportedTransportsInConfigurersOrder(
    support: ApiMethodTransportSupport,
    configurersOrder: RequestTransport[],
    provided: ProvidedTransports
): RequestTransport[] {
    const notProvided = preferredNotProvided(support, provided);
    if (notProvided.length > 0) throw new PreferredTransportNotProvidedError(support, notProvided);
    const supported = supportedTransportsInConfigurersOrder(support, configurersOrder);
    if (supported.length === 0) throw new NoSupportedTransportInConfigurersOrderError(support, configurersOrder);
    const usable = supported.filter((t) => provided[t] === true);
    if (usable.length === 0) throw new TransportsNotProvidedError(support, supported);
    return usable;
}

/**
 * On construction of an API method: the transports its trigger subscribes
 * through, the supported subscription transports in the configurer's
 * subscriptions order that were provided. A trigger polls through the reads
 * when it has none, so an empty list is no error, except where the support
 * takes pushes only through subscription transports that were not provided:
 * an app that asks for pushes and has nothing to push them is told.
 *
 * @param support The API method's transport support.
 * @param configurersOrder The configurer's subscriptions order.
 * @param provided Which transports were provided.
 * @param capable The transports that can serve subscriptions on the chain.
 * @returns The supported subscription transports that were provided, in order; empty when the trigger polls.
 * @throws PreferredTransportNotProvidedError When the API method prefers a transport that was not provided.
 * @throws TransportsNotProvidedError When the support takes pushes only through subscription transports none of
 *   which was provided.
 */
export function providedSubscriptionTransports(
    support: ApiMethodTransportSupport,
    configurersOrder: RequestTransport[],
    provided: ProvidedTransports,
    capable: readonly RequestTransport[]
): RequestTransport[] {
    const notProvided = preferredNotProvided(support, provided);
    if (notProvided.length > 0) throw new PreferredTransportNotProvidedError(support, notProvided);
    const usable = supportedTransportsInConfigurersOrder(support, configurersOrder).filter((t) => provided[t] === true);
    const onlyCapable = support !== 'any' && 'only' in support ? support.only.filter((t) => capable.includes(t)) : [];
    if (usable.length === 0 && onlyCapable.length > 0) throw new TransportsNotProvidedError(support, onlyCapable);
    return usable;
}

/**
 * The seat a subscription asks for in one transport's pool: `only` when the
 * API method takes pushes only through the transports it lists and lists
 * this one, `prefer` when it prefers this one, and `any` otherwise.
 *
 * @param support The API method's transport support.
 * @param transport The pool's transport.
 * @returns The seat priority.
 */
export function seatPriorityOf(support: ApiMethodTransportSupport, transport: RequestTransport): SeatPriority {
    if (support === 'any') return 'any';
    if ('only' in support) return support.only.includes(transport) ? 'only' : 'any';
    return support.prefer.includes(transport) ? 'prefer' : 'any';
}

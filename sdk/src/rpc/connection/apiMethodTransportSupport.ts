import { type SeatPriority } from './transport/websocket/seatPool.js';

/** The transports a request can go through: http, the websocket and the wallet. */
export const REQUEST_TRANSPORTS = ['http', 'websocket', 'wallet'] as const;

/** A transport a request can go through: http, the websocket or the wallet. */
export type RequestTransport = (typeof REQUEST_TRANSPORTS)[number];

/** The transports that serve subscriptions: the websocket and the wallet. */
export const SUBSCRIPTION_TRANSPORTS = ['websocket', 'wallet'] as const;

/** A transport that serves subscriptions: the websocket or the wallet. */
export type SubscriptionTransport = (typeof SUBSCRIPTION_TRANSPORTS)[number];

/** The order Ethereum's transports are tried in, per kind of request; the configurer's. */
export interface EthereumOrder {
    calls?: RequestTransport[];
    logs?: RequestTransport[];
    subscriptions?: SubscriptionTransport[];
}

/** A kind of request a configurer's order is given for. */
export type RequestKind = keyof EthereumOrder;

/**
 * The transports an API method supports for one kind of request: only the
 * ones it lists, the ones it lists first and then the rest in the
 * configurer's order, or any transport in the configurer's order.
 */
export type TransportChoice = { only: RequestTransport[] } | { prefer: RequestTransport[] } | 'any';

/**
 * The transports an API method supports: one choice for every kind of
 * request it makes, or one choice per kind of request for a method that
 * needs each kind it names. A method whose reads get its backlog and whose
 * pushes update it names both, its reads' kind (`calls` or `logs`) and
 * `subscriptions`, e.g. `{ calls: { only: ['http'] }, subscriptions: { prefer: ['websocket', 'wallet'] } }`:
 * it is refused when it is made if the app provided no transport a named
 * kind's choice allows. A kind it does not name is `any`.
 */
export type ApiMethodTransportSupport = TransportChoice | Partial<Record<RequestKind, TransportChoice>>;

/**
 * Whether a transport support gives one choice per kind of request.
 *
 * @param support The API method's transport support.
 * @returns `true` for one choice per kind.
 */
const isPerKind = (support: ApiMethodTransportSupport): support is Partial<Record<RequestKind, TransportChoice>> =>
    support !== 'any' && !('only' in support) && !('prefer' in support);

/**
 * The choice a transport support makes for one kind of request.
 *
 * @param support The API method's transport support.
 * @param kind The kind of request.
 * @returns The choice: the kind's own, `any` for a kind a per-kind support does not name, or the one for every kind.
 */
export const transportChoiceFor = (support: ApiMethodTransportSupport, kind: RequestKind): TransportChoice =>
    isPerKind(support) ? (support[kind] ?? 'any') : support;

/**
 * Which of a chain's transports were provided: `true` for one the app
 * configured, `false` for one the chain can have but the app did not
 * configure. A transport the chain cannot have for requests (the Solana
 * wallet, which only signs) is left out.
 */
export type ProvidedTransports = Partial<Record<RequestTransport, boolean>>;

/** Where an API method's transport support is applied: the chain, and which kind of request's order. */
export interface TransportsOf {
    chain: 'ethereum' | 'solana';
    kind: RequestKind;
}

/**
 * A chain's transports as the app configured them, which every API method's
 * transport support is applied to: the chain, the order each kind of request
 * goes through (Ethereum's is the configurer's, Solana's is fixed), and which
 * transports the app provided.
 */
export interface ConfiguredTransports {
    chain: TransportsOf['chain'];
    order: Record<RequestKind, RequestTransport[]>;
    provided: ProvidedTransports;
}

/**
 * Transports as `createConnections` names them, e.g. `ethereum.http or ethereum.wallet`.
 *
 * @param of The chain.
 * @param transports The transports.
 * @returns Their names, joined.
 */
const named = ({ chain }: TransportsOf, transports: readonly RequestTransport[]): string => {
    const names = transports.map((transport) => `${chain}.${transport}`);
    return names.length <= 1 ? names.join('') : `${names.slice(0, -1).join(', ')} or ${names[names.length - 1]}`;
};

/**
 * Where the order a kind of request goes through is set: `ethereum.order.calls`, or, for Solana, whose order is fixed,
 * the transports that order is.
 *
 * @param of The chain and the kind of request.
 * @param configurersOrder That order.
 * @returns The order, as a developer reads it.
 */
const orderNamed = (of: TransportsOf, configurersOrder: readonly RequestTransport[]): string =>
    of.chain === 'ethereum'
        ? `ethereum.order.${of.kind} (${configurersOrder.join(', ')})`
        : `Solana's ${of.kind}, which only go through ${named(of, configurersOrder)}`;

/** Thrown on construction of an API method when its transport support rules out every transport in the order it goes through. */
export class NoSupportedTransportInConfigurersOrderError extends Error {
    constructor(
        readonly of: TransportsOf,
        readonly support: ApiMethodTransportSupport,
        readonly configurersOrder: RequestTransport[]
    ) {
        const choice = transportChoiceFor(support, of.kind);
        super(
            choice !== 'any' && 'only' in choice
                ? `The API method was asked to use only ${named(of, choice.only)} for its ${of.kind}, which ${choice.only.length === 1 ? 'is' : 'are all'} not in ${orderNamed(of, configurersOrder)}.`
                : `The API method's transport support leaves nothing in ${orderNamed(of, configurersOrder)}.`
        );
        this.name = 'NoSupportedTransportInConfigurersOrderError';
    }
}

/** Thrown on construction of an API method when createConnections was given none of the transports it may use. */
export class TransportsNotProvidedError extends Error {
    constructor(
        readonly of: TransportsOf,
        readonly support: ApiMethodTransportSupport,
        readonly supported: RequestTransport[]
    ) {
        super(
            supported.length === 1
                ? `The API method can only use ${named(of, supported)}, which createConnections was not given. Add it to the options of createConnections.`
                : `The API method can only use ${named(of, supported)}, and createConnections was given none of them. Add one to the options of createConnections.`
        );
        this.name = 'TransportsNotProvidedError';
    }
}

/**
 * The transports in the configurer's order for one kind of request that the API method's choice for it allows, its
 * preferred ones first.
 *
 * @param choice The API method's choice for the kind of request.
 * @param configurersOrder The configurer's order for that kind of request.
 * @returns The supported transports, in order.
 */
export function supportedTransportsInConfigurersOrder(
    choice: TransportChoice,
    configurersOrder: RequestTransport[]
): RequestTransport[] {
    if (choice === 'any') return configurersOrder;
    if ('only' in choice) return configurersOrder.filter((t) => choice.only.includes(t));
    const preferred = choice.prefer.filter((t) => configurersOrder.includes(t));
    return [...preferred, ...configurersOrder.filter((t) => !preferred.includes(t))];
}

/**
 * On construction of an API method: the supported transports in the configurer's order that were provided.
 *
 * @param support The API method's transport support.
 * @param configurersOrder The configurer's order for one kind of request.
 * @param provided Which transports were provided.
 * @param of The chain and the kind of request, which the errors name.
 * @returns The supported transports that were provided, in order; a preferred one the app did not provide is left
 *   out, so the API method goes through the rest.
 * @throws NoSupportedTransportInConfigurersOrderError When the API method supports none of the transports in the configurer's order.
 * @throws TransportsNotProvidedError When none of the supported transports in the configurer's order was provided.
 */
export function providedSupportedTransportsInConfigurersOrder(
    support: ApiMethodTransportSupport,
    configurersOrder: RequestTransport[],
    provided: ProvidedTransports,
    of: TransportsOf
): RequestTransport[] {
    const supported = supportedTransportsInConfigurersOrder(transportChoiceFor(support, of.kind), configurersOrder);
    if (supported.length === 0) throw new NoSupportedTransportInConfigurersOrderError(of, support, configurersOrder);
    const usable = supported.filter((t) => provided[t] === true);
    if (usable.length === 0) throw new TransportsNotProvidedError(of, support, supported);
    return usable;
}

/**
 * On construction of an API method: the transports a kind of its requests
 * goes through on a chain, the chain's order for that kind with the
 * transport support applied, kept to those the app provided.
 *
 * @param support The API method's transport support.
 * @param configured The chain's transports as the app configured them.
 * @param kind The kind of request.
 * @returns The transports, in order.
 * @throws As `providedSupportedTransportsInConfigurersOrder`, when the configuration cannot serve the support.
 */
export const providedTransportsFor = (
    support: ApiMethodTransportSupport,
    configured: ConfiguredTransports,
    kind: RequestKind
): RequestTransport[] =>
    providedSupportedTransportsInConfigurersOrder(support, configured.order[kind], configured.provided, {
        chain: configured.chain,
        kind,
    });

/**
 * On construction of an API method: the transports its trigger subscribes
 * through, the supported subscription transports in the configurer's
 * subscriptions order that were provided. A trigger polls through the reads
 * when it has none, so an empty list is no error, except where the support
 * takes pushes only through subscription transports that were not provided,
 * or names `subscriptions` as a kind it needs: an app that asks for pushes
 * and has nothing to push them is told.
 *
 * @param support The API method's transport support.
 * @param configurersOrder The configurer's subscriptions order.
 * @param provided Which transports were provided.
 * @param capable The transports that can serve subscriptions on the chain.
 * @param chain The chain, which the errors name.
 * @returns The supported subscription transports that were provided, in order; empty when the trigger polls. A
 *   preferred one the app did not provide is left out.
 * @throws TransportsNotProvidedError When the support takes pushes only through subscription transports none of
 *   which was provided, or needs pushes and none it allows was provided.
 */
export function providedSubscriptionTransports(
    support: ApiMethodTransportSupport,
    configurersOrder: RequestTransport[],
    provided: ProvidedTransports,
    capable: readonly RequestTransport[],
    chain: TransportsOf['chain']
): RequestTransport[] {
    const of: TransportsOf = { chain, kind: 'subscriptions' };
    const choice = transportChoiceFor(support, 'subscriptions');
    const supported = supportedTransportsInConfigurersOrder(choice, configurersOrder);
    const usable = supported.filter((t) => provided[t] === true);
    const onlyCapable = choice !== 'any' && 'only' in choice ? choice.only.filter((t) => capable.includes(t)) : [];
    if (usable.length === 0 && onlyCapable.length > 0) throw new TransportsNotProvidedError(of, support, onlyCapable);
    const needed = isPerKind(support) && support.subscriptions !== undefined;
    if (usable.length === 0 && needed)
        throw new TransportsNotProvidedError(of, support, supported.filter((t) => capable.includes(t)));
    return usable;
}

/**
 * The seat a subscription asks for in one transport's pool, from the API
 * method's choice for its subscriptions: `only` when it takes pushes only
 * through the transports it lists and lists this one, `prefer` when it
 * prefers this one, and `any` otherwise.
 *
 * @param support The API method's transport support.
 * @param transport The pool's transport.
 * @returns The seat priority.
 */
export function seatPriorityOf(support: ApiMethodTransportSupport, transport: RequestTransport): SeatPriority {
    const choice = transportChoiceFor(support, 'subscriptions');
    if (choice === 'any') return 'any';
    if ('only' in choice) return choice.only.includes(transport) ? 'only' : 'any';
    return choice.prefer.includes(transport) ? 'prefer' : 'any';
}

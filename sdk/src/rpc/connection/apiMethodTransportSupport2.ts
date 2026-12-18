import { type SeatPriority } from './transport/websocket/seatPool2.js';

/** The transports a request can go through: http, the websocket and the wallet. */
export const REQUEST_TRANSPORTS = ['http', 'websocket', 'wallet'] as const;

/** A transport a request can go through: http, the websocket or the wallet. */
export type RequestTransport = (typeof REQUEST_TRANSPORTS)[number];

/** The transports that serve subscriptions: the websocket and the wallet. */
export const SUBSCRIPTION_TRANSPORTS = ['websocket', 'wallet'] as const;

/** A transport that serves subscriptions: the websocket or the wallet. */
export type SubscriptionTransport = (typeof SUBSCRIPTION_TRANSPORTS)[number];

/** The kind of request a connector with subscriptions has: pushes, through the transports that serve subscriptions. */
export type SubscriptionsKind = 'subscriptions';

/**
 * The transports the connector was configured with that can serve one kind of request: those that serve
 * subscriptions for `subscriptions`, and every one for the rest.
 *
 * @template TKind The kind of request.
 * @template TTransport The transports the connector was configured with.
 */
export type CapableTransports<TKind extends string, TTransport extends RequestTransport> = TKind extends SubscriptionsKind
    ? Extract<TTransport, SubscriptionTransport>
    : TTransport;

/**
 * Whether a union has several members: `true` for two or more, `false` for one or none.
 *
 * @template T The union.
 * @template TEvery Every member of it, which each is checked against.
 */
export type Several<T, TEvery = T> = [T] extends [never] ? false : T extends unknown ? ([Exclude<TEvery, T>] extends [never] ? false : true) : never;

/**
 * The kinds of request several of the transports the connector was configured with can serve: the configurer must
 * give the order for each of them.
 *
 * @template TRequestKind The kinds of request the connector has, its module's.
 * @template TTransport The transports the connector was configured with.
 */
export type KindsServedBySeveral<TRequestKind extends string, TTransport extends RequestTransport> = {
    [TKind in TRequestKind]: Several<CapableTransports<TKind, TTransport>> extends true ? TKind : never;
}[TRequestKind];

/**
 * The order a connector's transports are tried in, per kind of request it has; the configurer's. A kind it leaves
 * out goes through the connector's own order.
 *
 * @template TRequestKind The kinds of request the connector has, its module's.
 * @template TTransport The transports the connector was configured with.
 */
export type ConfigurersOrder<TRequestKind extends string, TTransport extends RequestTransport> = {
    [TKind in TRequestKind]?: CapableTransports<TKind, TTransport>[];
};

/**
 * The configurer's order as given, when it names every kind of request several of the transports the connector was
 * configured with can serve. Anything else is `never`, so an order that leaves out such a kind does not compile.
 *
 * @template TOrder The configurer's order, as given.
 * @template TRequestKind The kinds of request the connector has, its module's.
 * @template TTransport The transports the connector was configured with.
 */
export type ConfigurersOrderGiven<
    TOrder extends ConfigurersOrder<TRequestKind, TTransport>,
    TRequestKind extends string,
    TTransport extends RequestTransport,
> = [Exclude<KindsServedBySeveral<TRequestKind, TTransport>, keyof TOrder>] extends [never] ? TOrder : never;

/** Only the transports listed. */
export interface TransportChoiceOnly<TTransport extends RequestTransport> {
    only: TTransport[];
}

/** The transports listed first, then the rest in the configurer's order. */
export interface TransportChoicePrefer<TTransport extends RequestTransport> {
    prefer: TTransport[];
}

/**
 * The transports an API method supports for one kind of request: only the
 * ones it lists, the ones it lists first and then the rest in the
 * configurer's order, or any transport in the configurer's order.
 *
 * @template TTransport The transports the connector was configured with, so a choice can name only those.
 */
export type TransportChoice<TTransport extends RequestTransport> =
    | TransportChoiceOnly<TTransport>
    | TransportChoicePrefer<TTransport>
    | 'any';

/** One choice per kind of request the connector has, naming only the transports that can serve that kind. A kind it does not name is `any`. */
export type TransportChoicePerKind<TRequestKind extends string, TTransport extends RequestTransport> = {
    [TKind in TRequestKind]?: TransportChoice<CapableTransports<TKind, TTransport>>;
};

/**
 * The transports an API method supports: one choice for every kind of
 * request it makes, or one choice per kind of request for a method that
 * needs each kind it names. A method whose reads get its backlog and whose
 * pushes update it names both, its reads' kind and `subscriptions`: it is
 * refused when it is made if the app provided no transport a named kind's
 * choice allows. A kind it does not name is `any`.
 */
export type ApiMethodTransportSupport<TRequestKind extends string, TTransport extends RequestTransport> =
    | TransportChoice<TTransport>
    | TransportChoicePerKind<TRequestKind, TTransport>;

/**
 * The choice a transport support makes for one kind of request.
 *
 * @param support The API method's transport support.
 * @param kind The kind of request.
 * @returns The choice: the kind's own, `any` for a kind a per-kind support does not name, or the one for every kind.
 */
export const transportChoiceFor = <TRequestKind extends string, TTransport extends RequestTransport>(
    support: ApiMethodTransportSupport<TRequestKind, TTransport>,
    kind: TRequestKind
): TransportChoice<TTransport> =>
    support === 'any' || 'only' in support || 'prefer' in support ? support : (support[kind] ?? 'any');

/**
 * Which of a connector's transports were provided: `true` for one the app
 * configured, `false` for one the connector can have but the app did not
 * configure. A transport the connector cannot have for requests (a wallet
 * that only signs) is left out.
 */
export type ProvidedTransports<TTransport extends RequestTransport> = Partial<Record<TTransport, boolean>>;

/**
 * A connector's kind of request, where an API method's transport support is applied: the connector, the kind of
 * request, and whether that kind's order is the configurer's or fixed by the connector.
 */
export interface ConnectorRequestKind<TConnectorName extends string, TRequestKind extends string> {
    connector: TConnectorName;
    kind: TRequestKind;
    orderIsTheConfigurers: boolean;
}

/**
 * A connector's transports as the app configured them, which every API method's
 * transport support is applied to: the connector, the order each kind of request
 * it has goes through (the configurer's, or fixed by the connector), and which
 * transports the app provided.
 */
export interface ConfiguredTransports<TConnectorName extends string, TRequestKind extends string, TTransport extends RequestTransport> {
    connector: TConnectorName;
    order: Record<TRequestKind, TTransport[]>;
    orderIsTheConfigurers: boolean;
    provided: ProvidedTransports<TTransport>;
}

/**
 * Transports as the connections name them, `<connector>.<transport>`, joined.
 *
 * @param connectorRequestKind The connector.
 * @param transports The transports.
 * @returns Their names, joined.
 */
const named = <TConnectorName extends string, TRequestKind extends string>(
    { connector }: ConnectorRequestKind<TConnectorName, TRequestKind>,
    transports: readonly RequestTransport[]
): string => {
    const names = transports.map((transport) => `${connector}.${transport}`);
    return names.length <= 1 ? names.join('') : `${names.slice(0, -1).join(', ')} or ${names[names.length - 1]}`;
};

/**
 * Where the order a kind of request goes through is set: `<connector>.order.<kind>`, or, for a connector whose order
 * is fixed, the transports that order is.
 *
 * @param connectorRequestKind The connector and the kind of request.
 * @param configurersOrder That order.
 * @returns The order, as a developer reads it.
 */
const orderNamed = <TConnectorName extends string, TRequestKind extends string>(
    connectorRequestKind: ConnectorRequestKind<TConnectorName, TRequestKind>,
    configurersOrder: readonly RequestTransport[]
): string =>
    connectorRequestKind.orderIsTheConfigurers
        ? `${connectorRequestKind.connector}.order.${connectorRequestKind.kind} (${configurersOrder.join(', ')})`
        : `${connectorRequestKind.connector}'s ${connectorRequestKind.kind}, which only go through ${named(connectorRequestKind, configurersOrder)}`;

/** Thrown on construction of an API method when its transport support rules out every transport in the order it goes through. */
export class NoSupportedTransportInConfigurersOrderError<
    TConnectorName extends string,
    TRequestKind extends string,
    TTransport extends RequestTransport,
> extends Error {
    constructor(
        readonly connectorRequestKind: ConnectorRequestKind<TConnectorName, TRequestKind>,
        readonly support: ApiMethodTransportSupport<TRequestKind, TTransport>,
        readonly configurersOrder: TTransport[]
    ) {
        const choice = transportChoiceFor(support, connectorRequestKind.kind);
        super(
            choice !== 'any' && 'only' in choice
                ? `The API method was asked to use only ${named(connectorRequestKind, choice.only)} for its ${connectorRequestKind.kind}, which ${choice.only.length === 1 ? 'is' : 'are all'} not in ${orderNamed(connectorRequestKind, configurersOrder)}.`
                : `The API method's transport support leaves nothing in ${orderNamed(connectorRequestKind, configurersOrder)}.`
        );
        this.name = 'NoSupportedTransportInConfigurersOrderError';
    }
}

/** Thrown on construction of an API method when the connections were given none of the transports it may use. */
export class TransportsNotProvidedError<
    TConnectorName extends string,
    TRequestKind extends string,
    TTransport extends RequestTransport,
> extends Error {
    constructor(
        readonly connectorRequestKind: ConnectorRequestKind<TConnectorName, TRequestKind>,
        readonly support: ApiMethodTransportSupport<TRequestKind, TTransport>,
        readonly supported: TTransport[]
    ) {
        super(
            supported.length === 1
                ? `The API method can only use ${named(connectorRequestKind, supported)}, which the connections were not given. Add it to the options of its module.`
                : `The API method can only use ${named(connectorRequestKind, supported)}, and the connections were given none of them. Add one to the options of its module.`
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
export function supportedTransportsInConfigurersOrder<TTransport extends RequestTransport>(
    choice: TransportChoice<TTransport>,
    configurersOrder: TTransport[]
): TTransport[] {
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
 * @param connectorRequestKind The connector and the kind of request, which the errors name.
 * @returns The supported transports that were provided, in order; a preferred one the app did not provide is left
 *   out, so the API method goes through the rest.
 * @throws NoSupportedTransportInConfigurersOrderError When the API method supports none of the transports in the configurer's order.
 * @throws TransportsNotProvidedError When none of the supported transports in the configurer's order was provided.
 */
export function providedSupportedTransportsInConfigurersOrder<
    TConnectorName extends string,
    TRequestKind extends string,
    TTransport extends RequestTransport,
>(
    support: ApiMethodTransportSupport<TRequestKind, TTransport>,
    configurersOrder: TTransport[],
    provided: ProvidedTransports<TTransport>,
    connectorRequestKind: ConnectorRequestKind<TConnectorName, TRequestKind>
): TTransport[] {
    const supported = supportedTransportsInConfigurersOrder(transportChoiceFor(support, connectorRequestKind.kind), configurersOrder);
    if (supported.length === 0) throw new NoSupportedTransportInConfigurersOrderError(connectorRequestKind, support, configurersOrder);
    const usable = supported.filter((t) => provided[t] === true);
    if (usable.length === 0) throw new TransportsNotProvidedError(connectorRequestKind, support, supported);
    return usable;
}

/**
 * On construction of an API method: the transports a kind of its requests
 * goes through on a connector, the connector's order for that kind with the
 * transport support applied, kept to those the app provided.
 *
 * @param support The API method's transport support.
 * @param configured The connector's transports as the app configured them.
 * @param kind The kind of request.
 * @returns The transports, in order.
 * @throws As `providedSupportedTransportsInConfigurersOrder`, when the configuration cannot serve the support.
 */
export const providedTransportsFor = <TConnectorName extends string, TRequestKind extends string, TTransport extends RequestTransport>(
    support: ApiMethodTransportSupport<TRequestKind, TTransport>,
    configured: ConfiguredTransports<TConnectorName, TRequestKind, TTransport>,
    kind: TRequestKind
): TTransport[] =>
    providedSupportedTransportsInConfigurersOrder(support, configured.order[kind], configured.provided, {
        connector: configured.connector,
        kind,
        orderIsTheConfigurers: configured.orderIsTheConfigurers,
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
 * @param capable The transports that can serve subscriptions on the connector.
 * @param configured The connector, which the errors name, and whether its order is the configurer's.
 * @returns The supported subscription transports that were provided, in order; empty when the trigger polls. A
 *   preferred one the app did not provide is left out.
 * @throws TransportsNotProvidedError When the support takes pushes only through subscription transports none of
 *   which was provided, or needs pushes and none it allows was provided.
 */
export function providedSubscriptionTransports<
    TConnectorName extends string,
    TRequestKind extends string,
    TTransport extends RequestTransport,
>(
    support: ApiMethodTransportSupport<TRequestKind | SubscriptionsKind, TTransport>,
    configurersOrder: TTransport[],
    provided: ProvidedTransports<TTransport>,
    capable: readonly TTransport[],
    configured: ConfiguredTransports<TConnectorName, TRequestKind | SubscriptionsKind, TTransport>
): TTransport[] {
    const connectorRequestKind: ConnectorRequestKind<TConnectorName, TRequestKind | SubscriptionsKind> = {
        connector: configured.connector,
        kind: 'subscriptions',
        orderIsTheConfigurers: configured.orderIsTheConfigurers,
    };
    const choice = transportChoiceFor(support, 'subscriptions');
    const supported = supportedTransportsInConfigurersOrder(choice, configurersOrder);
    const usable = supported.filter((t) => provided[t] === true);
    const onlyCapable = choice !== 'any' && 'only' in choice ? choice.only.filter((t) => capable.includes(t)) : [];
    if (usable.length === 0 && onlyCapable.length > 0) throw new TransportsNotProvidedError(connectorRequestKind, support, onlyCapable);
    const needed = support !== 'any' && !('only' in support) && !('prefer' in support) && support.subscriptions !== undefined;
    if (usable.length === 0 && needed)
        throw new TransportsNotProvidedError(connectorRequestKind, support, supported.filter((t) => capable.includes(t)));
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
export function subscriptionSeatPriority<TRequestKind extends string, TTransport extends RequestTransport>(
    support: ApiMethodTransportSupport<TRequestKind | SubscriptionsKind, TTransport>,
    transport: TTransport
): SeatPriority {
    const choice = transportChoiceFor(support, 'subscriptions');
    if (choice === 'any') return 'any';
    if ('only' in choice) return choice.only.includes(transport) ? 'only' : 'any';
    return choice.prefer.includes(transport) ? 'prefer' : 'any';
}

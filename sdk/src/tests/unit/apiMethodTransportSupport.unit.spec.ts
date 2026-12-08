import {
    type ApiMethodTransportSupport,
    NoSupportedTransportInConfigurersOrderError,
    providedSubscriptionTransports,
    providedSupportedTransportsInConfigurersOrder,
    providedTransportsFor,
    seatPriorityOf,
    supportedTransportsInConfigurersOrder,
    transportChoiceFor,
    TransportsNotProvidedError,
} from '../../rpc/connection/apiMethodTransportSupport.js';

const ETHEREUM_CALLS = { chain: 'ethereum', kind: 'calls' } as const;
const SOLANA_CALLS = { chain: 'solana', kind: 'calls' } as const;
const ALL_PROVIDED = { http: true, websocket: true, wallet: true };
const SUBSCRIPTION_CAPABLE = ['websocket', 'wallet'] as const;

describe('an API method\'s choice of transports, applied to the configurer\'s order', () => {
    test('any keeps the configurer\'s order', () => {
        expect(supportedTransportsInConfigurersOrder('any', ['wallet', 'http'])).toEqual(['wallet', 'http']);
    });

    test('only keeps the configurer\'s order, of the transports it lists', () => {
        expect(supportedTransportsInConfigurersOrder({ only: ['http', 'websocket'] }, ['wallet', 'websocket', 'http'])).toEqual([
            'websocket',
            'http',
        ]);
    });

    test('prefer puts the transports it lists first, then the rest in the configurer\'s order', () => {
        expect(supportedTransportsInConfigurersOrder({ prefer: ['websocket'] }, ['http', 'wallet', 'websocket'])).toEqual([
            'websocket',
            'http',
            'wallet',
        ]);
    });
});

describe('a choice per kind of request', () => {
    test('one choice applies to every kind', () => {
        expect(transportChoiceFor({ only: ['http'] }, 'logs')).toEqual({ only: ['http'] });
        expect(transportChoiceFor('any', 'subscriptions')).toBe('any');
    });

    test('a per-kind support gives each kind it names its own choice, and any to the rest', () => {
        const support: ApiMethodTransportSupport = { calls: { only: ['http'] }, subscriptions: { prefer: ['websocket', 'wallet'] } };
        expect(transportChoiceFor(support, 'calls')).toEqual({ only: ['http'] });
        expect(transportChoiceFor(support, 'subscriptions')).toEqual({ prefer: ['websocket', 'wallet'] });
        expect(transportChoiceFor(support, 'logs')).toBe('any');
    });
});

describe('on construction of an API method', () => {
    test('the supported transports the app provided, in order: a preferred one it did not provide is left out', () => {
        expect(
            providedSupportedTransportsInConfigurersOrder({ prefer: ['websocket'] }, ['http', 'websocket'], { http: true, websocket: false }, ETHEREUM_CALLS)
        ).toEqual(['http']);
    });

    test('a support that rules out every transport in the order is refused, naming the order', () => {
        expect(() =>
            providedSupportedTransportsInConfigurersOrder({ only: ['wallet'] }, ['http', 'websocket'], ALL_PROVIDED, ETHEREUM_CALLS)
        ).toThrow(NoSupportedTransportInConfigurersOrderError);
        expect(() =>
            providedSupportedTransportsInConfigurersOrder({ only: ['wallet'] }, ['http', 'websocket'], ALL_PROVIDED, ETHEREUM_CALLS)
        ).toThrow('The API method was asked to use only ethereum.wallet for its calls, which is not in ethereum.order.calls (http, websocket).');
    });

    test('a support none of whose transports the app provided is refused, saying what to add to createConnections', () => {
        expect(() =>
            providedSupportedTransportsInConfigurersOrder({ only: ['http'] }, ['http', 'websocket'], { http: false, websocket: true }, ETHEREUM_CALLS)
        ).toThrow(
            'The API method can only use ethereum.http, which createConnections was not given. Add it to the options of createConnections.'
        );
        expect(() =>
            providedSupportedTransportsInConfigurersOrder('any', ['http', 'websocket'], { http: false, websocket: false }, ETHEREUM_CALLS)
        ).toThrow(TransportsNotProvidedError);
    });

    test('Solana\'s order is fixed, and the errors name the transports it goes through', () => {
        expect(() =>
            providedSupportedTransportsInConfigurersOrder({ only: ['websocket'] }, ['http'], { http: true }, SOLANA_CALLS)
        ).toThrow("which is not in Solana's calls, which only go through solana.http.");
    });

    test('a chain\'s configured transports give each kind of request its own order', () => {
        const configured = {
            chain: 'ethereum',
            order: { calls: ['http', 'wallet'], logs: ['http'], subscriptions: ['websocket', 'wallet'] },
            provided: { http: true, websocket: true, wallet: true },
        } as const;
        const support: ApiMethodTransportSupport = { calls: { prefer: ['wallet'] } };
        expect(
            providedTransportsFor(support, { ...configured, order: { ...configured.order, calls: [...configured.order.calls], logs: [...configured.order.logs], subscriptions: [...configured.order.subscriptions] } }, 'calls')
        ).toEqual(['wallet', 'http']);
    });
});

describe('the transports a subscription goes through', () => {
    test('with nothing to subscribe through, the trigger polls: an empty list, no error', () => {
        expect(providedSubscriptionTransports('any', ['websocket', 'wallet'], { websocket: false, wallet: false }, SUBSCRIPTION_CAPABLE, 'ethereum')).toEqual([]);
    });

    test('pushes taken only through transports none of which was provided are refused', () => {
        expect(() =>
            providedSubscriptionTransports({ only: ['websocket'] }, ['websocket'], { websocket: false }, SUBSCRIPTION_CAPABLE, 'ethereum')
        ).toThrow(TransportsNotProvidedError);
    });

    test('a per-kind support that names subscriptions needs them: none provided is refused', () => {
        expect(() =>
            providedSubscriptionTransports(
                { calls: { only: ['http'] }, subscriptions: { prefer: ['websocket'] } },
                ['websocket', 'wallet'],
                { websocket: false, wallet: false },
                SUBSCRIPTION_CAPABLE,
                'ethereum'
            )
        ).toThrow(TransportsNotProvidedError);
    });

    test('a per-kind support that does not name subscriptions polls when there is nothing to subscribe through', () => {
        expect(
            providedSubscriptionTransports({ calls: { only: ['http'] } }, ['websocket'], { websocket: false }, SUBSCRIPTION_CAPABLE, 'ethereum')
        ).toEqual([]);
    });
});

describe('the seat a subscription asks for', () => {
    test('only for a transport an only support lists, prefer for one a prefer support lists, any otherwise', () => {
        expect(seatPriorityOf({ only: ['websocket'] }, 'websocket')).toBe('only');
        expect(seatPriorityOf({ only: ['websocket'] }, 'wallet')).toBe('any');
        expect(seatPriorityOf({ prefer: ['wallet'] }, 'wallet')).toBe('prefer');
        expect(seatPriorityOf('any', 'websocket')).toBe('any');
    });

    test('a per-kind support takes the seat from its subscriptions\' choice', () => {
        expect(seatPriorityOf({ calls: { only: ['http'] }, subscriptions: { only: ['wallet'] } }, 'wallet')).toBe('only');
        expect(seatPriorityOf({ calls: { only: ['http'] } }, 'websocket')).toBe('any');
    });
});

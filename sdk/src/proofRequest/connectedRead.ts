import {
    catchError,
    combineLatest,
    defaultIfEmpty,
    defer,
    distinctUntilChanged,
    filter,
    map,
    merge,
    type Observable,
    of,
    skip,
    switchMap,
    take,
    takeUntil,
    throwError,
} from 'rxjs';
import { type EthereumProvider } from '@nori-zk/ethereum-solana-bridge/iso-provider';
import { type RunningMachine } from '@yaw-rx/ystate';
import {
    type ConnectionNotReadyError,
    type TransportName,
    type TransportState,
} from '../rpc/connection/connectionNotReady.js';
import {
    type ApiMethodTransportSupport,
    providedTransportsFor,
    type RequestTransport,
} from '../rpc/connection/apiMethodTransportSupport.js';
import { type ConnectionProbeMachine } from '../rpc/connection/probe/connectionProbe.impl.js';
import { foundDisconnected$ } from '../rpc/connection/probe/connectionProbeOutcomes.js';
import {
    type ChainConnections,
    ethereumCallsUsable$,
    forCalls$,
    forLogs$,
    forSolana$,
    forTransport$,
    solanaCallsUsable$,
    solanaWalletUsable$,
    transportUsable$,
} from '../rpc/connection/connections.js';
import { type SolanaRpc } from '../rpc/solana/transport/http.js';

/** Which of the two chains. */
export type ConnectionName = keyof ChainConnections;

/** One Ethereum transport, by name: `ethereum.http`, `ethereum.websocket`, `ethereum.wallet`. */
export type ChainTransportName = `ethereum.${RequestTransport}`;

/** An RPC connection a read or send machine uses: a chain, one Ethereum transport, or the Solana wallet. */
export type RpcConnection = ConnectionName | ChainTransportName | 'solana.wallet';

/**
 * Runs one read on Ethereum, through the transports of its order; the read
 * is given the transport's provider. Unsubscribing cancels it.
 */
export type ChainRead = <T>(read: (provider: EthereumProvider) => Observable<T>) => Observable<T>;

/**
 * Runs one read on Solana, through its RPC; the read is given the RPC.
 * Unsubscribing cancels it.
 */
export type SolanaRead = <T>(read: (rpc: SolanaRpc) => Observable<T>) => Observable<T>;

/**
 * What one read goes through: a runner per chain, and one for the Ethereum
 * transport the read needs. Ethereum's runs its part of the read on the
 * first ready transport in its order and moves on to the next when one
 * fails to reach its node; Solana's runs its part on its RPC. Either way a
 * failure is told to the transport of the chain it happened on.
 * `transport` runs it on the transport `needs` names, and only there.
 */
export interface ConnectedReadClients {
    ethereum: ChainRead;
    solana: SolanaRead;
    transport: ChainRead;
}

/** How one read through the connections came back: its value, or what it failed with. */
export type ConnectedRead<T> = { outcome: 'succeeded'; value: T } | { outcome: 'failed'; error: unknown };

/** Both chains, the ones a read needs unless it says otherwise. */
const BOTH_CHAINS: RpcConnection[] = ['ethereum', 'solana'];

/**
 * Whether a need names one Ethereum transport.
 *
 * @param need What a read needs.
 * @returns `true` for an Ethereum transport.
 */
const isTransportNeed = (need: RpcConnection): need is ChainTransportName => need.startsWith('ethereum.');

/**
 * A transport need's transport.
 *
 * @param need The transport, by name.
 * @returns Its kind.
 */
const transportOf = (need: ChainTransportName) => need.split('.')[1] as RequestTransport;

/**
 * On construction of an API method that reads through the connections:
 * checks that the configuration can serve its transport support on each
 * chain the read needs, so a support it can never serve is refused at once
 * rather than left waiting.
 *
 * @param connections The two chains.
 * @param kind Whether Ethereum's calls or logs order applies.
 * @param needs What the read needs.
 * @param support The API method's transport support.
 * @throws As `providedSupportedTransportsInConfigurersOrder`, when the configuration cannot serve the support.
 */
export function checkTransportSupport(
    connections: ChainConnections,
    kind: 'calls' | 'logs' = 'calls',
    needs: RpcConnection[] = BOTH_CHAINS,
    support: ApiMethodTransportSupport = 'any'
): void {
    for (const { configuredTransports } of [connections.ethereum, connections.solana])
        if (needs.includes(configuredTransports.chain)) providedTransportsFor(support, configuredTransports, kind);
}

/**
 * The runners a read goes through: Ethereum in its calls or logs order with
 * the API method's transport support applied, Solana through its RPC, and
 * the Ethereum transport `needs` names, every request on the subscriber's
 * turns. When `needs` names none, `transport` errors saying so.
 *
 * @param connections The two chains.
 * @param subscriber The machine the reads are for.
 * @param kind Whether Ethereum's calls or logs order applies.
 * @param needs What the read needs.
 * @param support The API method's transport support (default: any transport in the configurer's order).
 * @returns The runner per chain, and the transport's.
 */
export function connectedReadClientsOf(
    connections: ChainConnections,
    subscriber: RunningMachine,
    kind: 'calls' | 'logs' = 'calls',
    needs: RpcConnection[] = BOTH_CHAINS,
    support: ApiMethodTransportSupport = 'any'
): ConnectedReadClients {
    const through = kind === 'logs' ? forLogs$ : forCalls$;
    const transportNeed = needs.find(isTransportNeed);
    return {
        ethereum: (read) => through(connections.ethereum, subscriber, read, support),
        solana: (read) => forSolana$(connections.solana, subscriber, read),
        transport: (read) =>
            transportNeed === undefined
                ? throwError(
                      () =>
                          new Error(
                              'The read uses clients.transport without saying which Ethereum transport it needs. Add ethereum.http, ethereum.websocket or ethereum.wallet to its needs.'
                          )
                  )
                : forTransport$(connections.ethereum, transportOf(transportNeed), subscriber, read),
    };
}

/**
 * Whether a need can serve a read, as it changes: Ethereum while a
 * transport in its calls order is usable, Solana while its http is, an
 * Ethereum transport while it is.
 *
 * @param connections The two chains.
 * @param need What the read needs.
 * @param whileConnecting Count a transport re-checking itself as usable.
 * @param support The API method's transport support: Ethereum counts only the transports it allows.
 * @param kind Whether Ethereum's calls or logs order applies.
 * @returns `true` while it can.
 */
function needUsable$(
    connections: ChainConnections,
    need: RpcConnection,
    whileConnecting: boolean,
    support: ApiMethodTransportSupport,
    kind: 'calls' | 'logs'
) {
    if (need === 'ethereum') return ethereumCallsUsable$(connections.ethereum, whileConnecting, support, kind);
    if (need === 'solana') return solanaCallsUsable$(connections.solana, whileConnecting);
    if (need === 'solana.wallet') return solanaWalletUsable$(connections.solana);
    return transportUsable$(connections.ethereum, transportOf(need), whileConnecting);
}

/**
 * The needs that cannot serve a read, each time one changes: from each
 * need's connection machines' nodes.
 *
 * @param connections The two chains.
 * @param whileConnecting Count a transport re-checking itself as able: what a
 *   failed request did is decided once its check settles.
 * @param needs What the read needs.
 * @param support The API method's transport support.
 * @param kind Whether Ethereum's calls or logs order applies.
 * @returns The needs that cannot serve a read, in the order of `needs`.
 */
export function notReady$(
    connections: ChainConnections,
    whileConnecting = false,
    needs: RpcConnection[] = BOTH_CHAINS,
    support: ApiMethodTransportSupport = 'any',
    kind: 'calls' | 'logs' = 'calls'
): Observable<RpcConnection[]> {
    return combineLatest(needs.map((need) => needUsable$(connections, need, whileConnecting, support, kind))).pipe(
        map((usable) => needs.filter((_need, i) => !usable[i]))
    );
}

/**
 * Whether two lists of needs are the same.
 *
 * @param a A list of needs.
 * @param b Another list of needs.
 * @returns `true` when they hold the same needs in the same order.
 */
function sameNames(a: RpcConnection[], b: RpcConnection[]): boolean {
    return a.length === b.length && a.every((name, i) => name === b[i]);
}

/**
 * Emits once the needs of a read can serve it: at once if they already can.
 *
 * @param connections The two chains.
 * @param needs What the read needs (default: both chains).
 * @param support The API method's transport support (default: any transport in the configurer's order).
 * @param kind Whether Ethereum's calls or logs order applies (default: calls).
 * @returns A single emission when they are ready.
 */
export function bothReady$(
    connections: ChainConnections,
    needs: RpcConnection[] = BOTH_CHAINS,
    support: ApiMethodTransportSupport = 'any',
    kind: 'calls' | 'logs' = 'calls'
): Observable<void> {
    return notReady$(connections, false, needs, support, kind).pipe(
        filter((names) => names.length === 0),
        take(1),
        map((): void => undefined)
    );
}

/**
 * Emits once some of the RPC connections a read machine uses become
 * unusable, naming them: at once if some already are.
 *
 * @param connections The two chains.
 * @param needs The RPC connections the read uses (default: both chains).
 * @param support The API method's transport support (default: any transport in the configurer's order).
 * @param kind Whether Ethereum's calls or logs order applies (default: calls).
 * @returns The unusable RPC connections, once.
 */
export function unusableRpcConnections$(
    connections: ChainConnections,
    needs: RpcConnection[] = BOTH_CHAINS,
    support: ApiMethodTransportSupport = 'any',
    kind: 'calls' | 'logs' = 'calls'
): Observable<RpcConnection[]> {
    return notReady$(connections, false, needs, support, kind).pipe(
        filter((names) => names.length > 0),
        take(1)
    );
}

/**
 * The probe of one Ethereum transport, once it exists: http's and the
 * websocket's from the start, the wallet's once its connection starts with
 * it, at the first wallet in use. Before that, and for a transport the app
 * did not configure, there is none.
 *
 * @param connections The two chains.
 * @param transport The Ethereum transport.
 * @returns Its probe, or `undefined` while there is none.
 */
function ethereumProbe$(connections: ChainConnections, transport: RequestTransport): Observable<ConnectionProbeMachine | undefined> {
    if (transport !== 'wallet') return of(connections.ethereum[transport].connectionProbe);
    const { wallet } = connections.ethereum;
    return wallet === undefined
        ? of(undefined)
        : merge(
              of(undefined).pipe(takeUntil(wallet.connection$)),
              wallet.connection$.pipe(map((connection) => connection.connectionProbe))
          );
}

/**
 * Whether one RPC dependency is unavailable, from its probe, as it changes:
 * Ethereum when the probe of every Ethereum transport configured has found
 * its connection disconnected, Solana when its http's probe has, one
 * Ethereum transport when its own probe has. A transport with no probe, as
 * the wallet before its connection starts, is unavailable. The Solana wallet
 * only signs and has no probe (spec 9.2), so it is unavailable while its
 * machine is not `ready`.
 *
 * @param connections The two chains.
 * @param need The RPC dependency.
 * @returns `true` while it is unavailable.
 */
function dependencyUnavailable$(connections: ChainConnections, need: RpcConnection): Observable<boolean> {
    if (need === 'solana') return foundDisconnected$(connections.solana.http.connectionProbe);
    if (need === 'solana.wallet') return solanaWalletUsable$(connections.solana).pipe(map((usable) => !usable));
    if (need === 'ethereum') {
        const { provided } = connections.ethereum.configuredTransports;
        const configured = (['http', 'websocket', 'wallet'] as const).filter((transport) => provided[transport]);
        return configured.length === 0
            ? of(true)
            : combineLatest(
                  configured.map((transport) => ethereumProbe$(connections, transport).pipe(switchMap(foundDisconnected$)))
              ).pipe(
                  map((disconnected) => disconnected.every(Boolean)),
                  distinctUntilChanged()
              );
    }
    return ethereumProbe$(connections, transportOf(need)).pipe(switchMap(foundDisconnected$));
}

/**
 * The RPC dependencies a machine depends on that are unavailable, from
 * their probes, as that set changes: each one whose probe has found it
 * disconnected. Whether the device or the RPC was at fault is for the
 * probes to say; this names only which dependency is missing. An empty list
 * means none is.
 *
 * @param connections The two chains.
 * @param needs The RPC dependencies (default: both chains).
 * @returns The unavailable dependencies, in the order of `needs`, each time the set changes.
 */
export function unavailableRpcDependencies$(
    connections: ChainConnections,
    needs: RpcConnection[] = BOTH_CHAINS
): Observable<RpcConnection[]> {
    return combineLatest(needs.map((need) => dependencyUnavailable$(connections, need))).pipe(
        map((unavailable) => needs.filter((_need, i) => unavailable[i])),
        distinctUntilChanged(sameNames)
    );
}

/**
 * Emits once some of the RPC dependencies a machine depends on become
 * unavailable, from their probes, naming them: at once if some already are.
 *
 * @param connections The two chains.
 * @param needs The RPC dependencies (default: both chains).
 * @returns The unavailable dependencies, once.
 */
export function rpcDependencyBecameUnavailable$(
    connections: ChainConnections,
    needs: RpcConnection[] = BOTH_CHAINS
): Observable<RpcConnection[]> {
    return unavailableRpcDependencies$(connections, needs).pipe(
        filter((unavailable) => unavailable.length > 0),
        take(1)
    );
}

/**
 * The needs a waiting machine waits on, each time the set changes while
 * some still cannot serve a read. The set the machine entered with is not
 * repeated: the first emission, the set as it stands when subscribed, is
 * skipped.
 *
 * @param connections The two chains.
 * @param needs What the read needs (default: both chains).
 * @param support The API method's transport support (default: any transport in the configurer's order).
 * @param kind Whether Ethereum's calls or logs order applies (default: calls).
 * @returns The needs that cannot serve a read, when that set changes.
 */
export function waitingOnChanged$(
    connections: ChainConnections,
    needs: RpcConnection[] = BOTH_CHAINS,
    support: ApiMethodTransportSupport = 'any',
    kind: 'calls' | 'logs' = 'calls'
): Observable<RpcConnection[]> {
    return notReady$(connections, false, needs, support, kind).pipe(
        distinctUntilChanged(sameNames),
        skip(1),
        filter((names) => names.length > 0)
    );
}

/**
 * The probe of a transport, by its name, once it exists.
 *
 * @param connections The two chains.
 * @param transport The transport's name.
 * @returns Its probe, or `undefined` while there is none.
 */
function transportProbe$(
    connections: ChainConnections,
    { transport }: TransportState
): Observable<ConnectionProbeMachine | undefined> {
    if (transport === 'solana.http') return of(connections.solana.http.connectionProbe);
    const [chainName, kind] = transport.split('.') as [string, RequestTransport];
    if (chainName !== 'ethereum') return of(undefined);
    return ethereumProbe$(connections, kind);
}

/**
 * Whether a transport tried for a request served, and the request got no response.
 *
 * @param tried The transport tried.
 * @returns `true` when it got no response.
 */
export const gotNoResponse = (tried: TransportState): boolean => 'state' in tried && tried.noResponse !== undefined;

/**
 * The needs that cannot serve a read after it failed for its connections:
 * once the probe of each transport that got no response has checked it
 * (`checkNow()`), the needs that cannot serve a read then, from their
 * connection machines' nodes. Empty means every need is usable, so the read
 * itself failed.
 *
 * @param connections The two chains.
 * @param error The failure, listing the transports tried.
 * @param needs What the read needs.
 * @param support The API method's transport support.
 * @param kind Whether Ethereum's calls or logs order applies.
 * @returns The needs that cannot serve a read, once the checks have settled.
 */
export function notReadyAfterRecheck$(
    connections: ChainConnections,
    error: ConnectionNotReadyError,
    needs: RpcConnection[],
    support: ApiMethodTransportSupport,
    kind: 'calls' | 'logs'
): Observable<RpcConnection[]> {
    const checks = error.notReady
        .filter(gotNoResponse)
        .map((tried) =>
            transportProbe$(connections, tried).pipe(
                take(1),
                // A probe that stopped ends its check without an outcome: its connection was stopped.
                switchMap((probe) => (probe === undefined ? of(undefined) : probe.checkNow().pipe(defaultIfEmpty(undefined))))
            )
        );
    return combineLatest(checks).pipe(
        defaultIfEmpty([]),
        take(1),
        switchMap(() => notReady$(connections, false, needs, support, kind).pipe(take(1)))
    );
}

/**
 * The need a transport that was not ready stands for: the transport itself
 * when the read names it, else its chain.
 *
 * @param transport The transport, by name.
 * @param needs What the read needs.
 * @returns The need.
 */
export const needOf = (transport: TransportName, needs: RpcConnection[]): RpcConnection =>
    needs.includes(transport as RpcConnection) ? (transport as RpcConnection) : (transport.split('.')[0] as ConnectionName);

/**
 * Runs one read through the connections, once: its value, or what it failed
 * with. Ethereum's part of the read goes through its runner (`forCalls$`, or
 * `forLogs$` for its logs), which runs it on the next transport in its
 * order, with the API method's transport support applied, when one fails to
 * reach its node; Solana's goes through its RPC (`forSolana$`); a part that
 * needs one Ethereum transport goes through `transport`. A read that failed
 * for its connections fails with `ConnectionNotReadyError`, naming every
 * transport tried.
 *
 * @param connections The two chains.
 * @param subscriber The machine the read is for, whose turns its requests take.
 * @param read The read, given the runners.
 * @param kind Whether Ethereum's calls or logs order applies.
 * @param needs What the read needs (default: both chains).
 * @param support The API method's transport support (default: any transport in the configurer's order).
 * @returns How the read came back, once.
 */
export function readThroughConnections$<T>(
    connections: ChainConnections,
    subscriber: RunningMachine,
    read: (clients: ConnectedReadClients) => Observable<T>,
    kind: 'calls' | 'logs' = 'calls',
    needs: RpcConnection[] = BOTH_CHAINS,
    support: ApiMethodTransportSupport = 'any'
): Observable<ConnectedRead<T>> {
    return defer(() => read(connectedReadClientsOf(connections, subscriber, kind, needs, support))).pipe(
        take(1),
        map((value): ConnectedRead<T> => ({ outcome: 'succeeded', value })),
        catchError((error: unknown) => of<ConnectedRead<T>>({ outcome: 'failed', error }))
    );
}

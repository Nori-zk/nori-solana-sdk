import { type RunningMachine } from '@yaw-rx/ystate';
import { type Block } from 'ethers';
import { map, type Observable, of, switchMap, take } from 'rxjs';
import { type ChainClock, positionReached$ } from '../../chains/chainClock.impl2.js';
import {
    type ApiMethodTransportSupport,
    type RequestTransport,
    subscriptionSeatPriority,
    type SubscriptionTransport,
} from '../connection/apiMethodTransportSupport2.js';
import { type ChainChanges, type Poll, startChainChangesMachine } from '../connection/chain/chainChanges.impl2.js';
import { type ConnectorWithReads } from '../connection/connections2.js';
import { type PushDecode, type SeatedSubscriptionEvent, type SeatPriority } from '../connection/transport/websocket/seatPool2.js';
import { type EthereumReadClients, type EthereumReadKind, type EthereumRequestKind } from './ethereumConnector2.js';
import { ethRpcRead$ } from './ethRpcRead.js';
import { decodeLog, decodeNewHead, type EthereumLog, type EthereumNewHead } from './pushes.js';
import { type EthereumLogsFilter } from './topics.js';

/** What Ethereum's changes machines are made from: the connector's reads, its clock and its subscription transports. */
export interface EthereumChangesSources {
    /** The connector's reads, which polls go through. */
    reads: ConnectorWithReads<EthereumReadKind, EthereumReadClients, RequestTransport>;
    /** The connector's clock, which says which block a poll reads. */
    clock$: Observable<ChainClock>;
    /**
     * The transports a trigger subscribes through for an API method's transport support, in the configurer's
     * subscriptions order: the ones given that serve subscriptions.
     */
    subscriptionTransports: (support: ApiMethodTransportSupport<EthereumRequestKind, RequestTransport>) => SubscriptionTransport[];
    /** The transports of a list whose machine is usable, in that order, as it changes. */
    usableInOrder$: (inOrder: SubscriptionTransport[]) => Observable<SubscriptionTransport[]>;
    /**
     * `eth_subscribe` on one transport, through that transport's pool on the tenant machine's behalf: whether it has
     * a seat, the node accepting it each time it is made, then each result, as `decodePush` reads it.
     */
    seatedSubscription$: <TPush>(
        transport: SubscriptionTransport,
        params: unknown[],
        decodePush: PushDecode<TPush>,
        priority: SeatPriority,
        tenantMachine: RunningMachine
    ) => Observable<SeatedSubscriptionEvent<TPush>>;
    /** How often a changes machine polls while no transport can subscribe. */
    pollIntervalMs: number;
}

/**
 * Ethereum's changes: one running chain changes machine per watch, which its caller owns and stops. Without a logs
 * filter, every new block; with one, the logs it matches.
 */
export interface EthereumChanges {
    (logsFilter?: undefined, support?: ApiMethodTransportSupport<EthereumRequestKind, RequestTransport>): ChainChanges<EthereumNewHead, Block>;
    (logsFilter: EthereumLogsFilter, support?: ApiMethodTransportSupport<EthereumRequestKind, RequestTransport>): ChainChanges<EthereumLog, EthereumLog>;
}

/**
 * A number as a JSON-RPC quantity, the form a subscription pushes it in: hex, `0x` first, no leading zeros.
 *
 * @param value The number.
 * @returns The quantity.
 */
const hexQuantity = (value: number): string => `0x${value.toString(16)}`;

/**
 * Ethereum's changes over its connector: subscribed on the first transport its API method's subscriptions go
 * through (the configurer's subscriptions order with the method's transport support applied) that is usable and has
 * a seat in its pool, else polling through the reads the support allows.
 *
 * Subscribed, it makes no call: each push is handed out on `pushed$` as it came, each new head (`EthereumNewHead`),
 * or with a logs filter each log (`EthereumLog`).
 *
 * Polling, each poll takes the block the Ethereum clock says the chain is at, with no request. When that block is
 * newer than the last one polled, it makes one call, which is the data, and hands out what came back on `polled$`:
 * with a logs filter the matching logs in that block, read from the clock and not from the last block read; with
 * none, the latest block (`Block`). While the connection is down nothing is polled, so the blocks that pass
 * meanwhile are left as a gap, as they are while a subscription is down.
 *
 * @param sources The connector's reads, clock and subscription transports.
 * @returns The changes: a running chain changes machine per watch; `changes` counts the changes. Its control:
 *   - `stop()`: stops the machine and its seat requests.
 */
export function ethereumChanges(sources: EthereumChangesSources): EthereumChanges {
    const { reads, clock$, pollIntervalMs } = sources;

    function changes(logsFilter?: undefined, support?: ApiMethodTransportSupport<EthereumRequestKind, RequestTransport>): ChainChanges<EthereumNewHead, Block>;
    function changes(logsFilter: EthereumLogsFilter, support?: ApiMethodTransportSupport<EthereumRequestKind, RequestTransport>): ChainChanges<EthereumLog, EthereumLog>;
    function changes(
        logsFilter?: EthereumLogsFilter,
        support: ApiMethodTransportSupport<EthereumRequestKind, RequestTransport> = 'any'
    ): ChainChanges<EthereumNewHead | EthereumLog, Block | EthereumLog> {
        const inOrder = sources.subscriptionTransports(support);
        const params = logsFilter === undefined ? ['newHeads'] : ['logs', logsFilter];
        const decodePush: PushDecode<EthereumNewHead | EthereumLog> = logsFilter === undefined ? decodeNewHead : decodeLog;
        /**
         * The subscription through one transport's pool, on the machine's behalf.
         *
         * @param started$ The running machine, once started.
         * @param transport The transport.
         * @returns The subscription.
         */
        const seated = (started$: Observable<RunningMachine>, transport: SubscriptionTransport) =>
            started$.pipe(
                take(1),
                switchMap((machine) =>
                    sources.seatedSubscription$(transport, params, decodePush, subscriptionSeatPriority(support, transport), machine)
                )
            );
        /**
         * The one call a poll makes, which is the data: the matching logs in `block`, or the latest block.
         *
         * @param machine The running machine, on whose turns the call goes.
         * @param block The block the clock says the chain is at.
         * @returns What the call returned, once.
         */
        const polled$ = (machine: RunningMachine, block: number): Observable<readonly (Block | EthereumLog)[]> =>
            logsFilter === undefined
                ? reads
                      .read$(
                          'calls',
                          machine,
                          (client) => ethRpcRead$(() => client.getBlock('latest'), 'Failed to read the latest block.'),
                          support
                      )
                      .pipe(map((latest) => (latest === null ? [] : [latest])))
                : reads
                      .read$(
                          'logs',
                          machine,
                          (client) =>
                              ethRpcRead$(
                                  () => client.getLogs({ ...logsFilter, fromBlock: block, toBlock: block }),
                                  `Log query over block ${block} failed.`
                              ),
                          support
                      )
                      .pipe(
                          map((logs) =>
                              // Each log in the shape a subscription pushes it.
                              logs.map(
                                  (log): EthereumLog => ({
                                      address: log.address,
                                      topics: log.topics,
                                      data: log.data,
                                      blockNumber: hexQuantity(log.blockNumber),
                                      blockHash: log.blockHash,
                                      transactionHash: log.transactionHash,
                                      transactionIndex: hexQuantity(log.transactionIndex),
                                      logIndex: hexQuantity(log.index),
                                      removed: log.removed,
                                  })
                              )
                          )
                      );
        return startChainChangesMachine({
            subscribable$: sources.usableInOrder$(inOrder),
            transports: inOrder,
            // Only the transports its support lets it subscribe through are asked for a seat.
            seatedOn: (started$): Partial<Record<SubscriptionTransport, Observable<SeatedSubscriptionEvent<EthereumNewHead | EthereumLog>>>> => ({
                ...(inOrder.includes('websocket') && { websocket: seated(started$, 'websocket') }),
                ...(inOrder.includes('wallet') && { wallet: seated(started$, 'wallet') }),
            }),
            // The block comes from the clock, with no request, so a poll's one call is the data itself.
            poll$: (lastBlock, machine): Observable<Poll<Block | EthereumLog> | undefined> =>
                clock$.pipe(
                    take(1),
                    switchMap((clock) => positionReached$(clock)),
                    switchMap((block) => {
                        if (lastBlock !== undefined && block <= lastBlock) return of(undefined);
                        return polled$(machine, block).pipe(map((polled) => ({ lastPolled: block, changed: polled.length > 0, polled })));
                    })
                ),
            callsUsable$: reads.readable$('calls', false, support),
            pollIntervalMs,
        });
    }
    return changes;
}

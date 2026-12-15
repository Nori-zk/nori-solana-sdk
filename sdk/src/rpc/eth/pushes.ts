import {
    isAtLeastStructure,
    isBoolean,
    isOptionalString,
    isString,
    isStringArray,
    type ValidatorFn,
} from '../../utils/validation/index.js';
import { type EthereumLogsFilter } from './topics.js';

/**
 * A new head that an `eth_subscribe` `newHeads` subscription pushes: the
 * block's header as the node gives it, its quantities as hex strings. The
 * optional fields arrive from the fork that added them on.
 */
export type EthereumNewHead = Readonly<{
    hash: string;
    parentHash: string;
    sha3Uncles: string;
    miner: string;
    stateRoot: string;
    transactionsRoot: string;
    receiptsRoot: string;
    logsBloom: string;
    difficulty: string;
    number: string;
    gasLimit: string;
    gasUsed: string;
    timestamp: string;
    extraData: string;
    mixHash: string;
    nonce: string;
    baseFeePerGas?: string;
    withdrawalsRoot?: string;
    blobGasUsed?: string;
    excessBlobGas?: string;
    parentBeaconBlockRoot?: string;
    requestsHash?: string;
}>;

/**
 * What an Ethereum changes machine's subscription pushes for its logs
 * filter: each new head without one, each log with one. The filter is
 * wrapped in a tuple, so `undefined`, which with `strictNullChecks` off is
 * assignable to the filter, still names new heads.
 */
export type EthereumPushOf<TFilter extends EthereumLogsFilter | undefined> = [TFilter] extends [undefined]
    ? EthereumNewHead
    : EthereumLog;

/**
 * A log that an `eth_subscribe` `logs` subscription pushes, as the node gives
 * it, its quantities as hex strings. A log a reorg took out of the chain is
 * pushed again with `removed` set.
 */
export type EthereumLog = Readonly<{
    address: string;
    topics: readonly string[];
    data: string;
    blockNumber: string;
    blockHash: string;
    transactionHash: string;
    transactionIndex: string;
    logIndex: string;
    removed: boolean;
}>;

/** A new head as a node pushes it: the header's fields, and any field a later fork adds. */
const isNewHead: ValidatorFn<EthereumNewHead> = isAtLeastStructure({
    hash: isString,
    parentHash: isString,
    sha3Uncles: isString,
    miner: isString,
    stateRoot: isString,
    transactionsRoot: isString,
    receiptsRoot: isString,
    logsBloom: isString,
    difficulty: isString,
    number: isString,
    gasLimit: isString,
    gasUsed: isString,
    timestamp: isString,
    extraData: isString,
    mixHash: isString,
    nonce: isString,
    baseFeePerGas: isOptionalString,
    withdrawalsRoot: isOptionalString,
    blobGasUsed: isOptionalString,
    excessBlobGas: isOptionalString,
    parentBeaconBlockRoot: isOptionalString,
    requestsHash: isOptionalString,
});

/** A log as a node pushes it, and any field a node adds to it. */
const isLog: ValidatorFn<EthereumLog> = isAtLeastStructure({
    address: isString,
    topics: isStringArray,
    data: isString,
    blockNumber: isString,
    blockHash: isString,
    transactionHash: isString,
    transactionIndex: isString,
    logIndex: isString,
    removed: isBoolean,
});

/**
 * A new head as a `newHeads` subscription's push. Pushes come from outside, so they are checked, not assumed.
 *
 * @param sent The push's result, as the node sent it.
 * @returns The new head, or `undefined` for one of another shape.
 */
export const decodeNewHead = (sent: unknown) => (isNewHead(sent) ? sent : undefined);

/**
 * A log as a `logs` subscription's push. Pushes come from outside, so they are checked, not assumed.
 *
 * @param sent The push's result, as the node sent it.
 * @returns The log, or `undefined` for one of another shape.
 */
export const decodeLog = (sent: unknown) => (isLog(sent) ? sent : undefined);

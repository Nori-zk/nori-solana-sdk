import { type Address, getBase64Encoder, type Signature } from '@solana/kit';
import { concatMap, EMPTY, expand, filter, from, last, map, type Observable, switchMap, take, toArray } from 'rxjs';
import { getUpdateAppliedEventDecoder, UPDATE_APPLIED_EVENT_DISCRIMINATOR } from '../../program/events/updateApplied.js';
import { TOKEN_PROGRAM_ADDRESS } from '../../program/programs/token.js';
import { stateAddress$ } from './programAddresses.js';
import { type SolanaRpc } from './transport/http.js';
import { solanaRpcRead$ } from './solanaRpcRead.js';
import { type SolanaTransactionLogs, transactionLogsOf$ } from './transactionLogs.js';

/** One bridge update that landed on Solana: its transaction, when it landed, and the beacon slot it proved up to. */
export interface BridgeUpdate {
    signature: string;
    slot: number;
    /** When its block was produced, in unix seconds; `null` when the node does not know. */
    blockTime: number | null;
    /** The beacon slot the update proved up to, which became the bridge's `latest_head`. */
    outputSlot: bigint;
}

/** How many signatures one page of the state account's transactions asks for (the RPC's maximum). */
const SIGNATURES_PER_PAGE = 1000;

/**
 * The bridge update a transaction carries, if it is one: a successful
 * transaction in which the bridge program itself emitted `UpdateApplied`.
 * Each `Program data:` log line belongs to the program running when it was
 * written, followed through the `invoke` and `success`/`failed` lines, so an
 * event another program writes in the same transaction is not taken for it.
 *
 * @param transaction The transaction's signature, slot, block time, error and logs.
 * @param programAddress The Nori Solana bridge program address.
 * @returns The bridge update, or `undefined` when the transaction is not one.
 */
export function bridgeUpdateOf(
    transaction: { signature: string } & Omit<SolanaTransactionLogs, 'signature'>,
    programAddress: Address = TOKEN_PROGRAM_ADDRESS
): BridgeUpdate | undefined {
    if (transaction.err !== null) return undefined;
    const running: string[] = [];
    for (const line of transaction.logs) {
        const invoked = /^Program (\S+) invoke \[\d+\]$/.exec(line);
        if (invoked) {
            running.push(invoked[1]);
            continue;
        }
        if (/^Program \S+ (success|failed)/.test(line)) {
            running.pop();
            continue;
        }
        if (!line.startsWith('Program data: ') || running.at(-1) !== programAddress) continue;
        const bytes = getBase64Encoder().encode(line.slice('Program data: '.length));
        const isUpdateApplied = UPDATE_APPLIED_EVENT_DISCRIMINATOR.every((byte, index) => bytes[index] === byte);
        if (!isUpdateApplied) continue;
        const { outputSlot } = getUpdateAppliedEventDecoder().decode(bytes);
        return {
            signature: transaction.signature,
            slot: transaction.slot,
            blockTime: transaction.blockTime,
            outputSlot,
        };
    }
    return undefined;
}

/** Where a backwards read of the bridge's updates has got to. */
interface BridgeUpdatesPage {
    /** The updates found so far, newest first. */
    found: BridgeUpdate[];
    /** The oldest signature read, where the next page starts before. */
    before: Signature | undefined;
    /** Whether the node has no older transactions of the state account. */
    historyEnded: boolean;
}

/**
 * The bridge's most recent updates, read backwards from the newest
 * transaction of its state account until `count` are found or the node's
 * history ends. Failed transactions are skipped without being read, and
 * each other transaction is read until enough updates are found, so mints,
 * which also list the state account, cost a read each.
 *
 * @param rpc The Solana RPC used for the reads.
 * @param programAddress The Nori Solana bridge program address.
 * @param count How many updates to find.
 * @returns The updates found, oldest first, and whether the node's history
 *   ended before `count` were found, once.
 */
export const bridgeUpdatesBefore$ = (
    rpc: SolanaRpc,
    programAddress: Address = TOKEN_PROGRAM_ADDRESS,
    count: number
): Observable<{ updates: BridgeUpdate[]; historyEnded: boolean }> =>
    stateAddress$(programAddress).pipe(
        switchMap((address) => {
            /** One page of signatures before `before`, read until enough updates are found. */
            const page$ = (before: Signature | undefined, found: BridgeUpdate[]): Observable<BridgeUpdatesPage> =>
                solanaRpcRead$(
                    (abortSignal) =>
                        rpc
                            .getSignaturesForAddress(address, {
                                commitment: 'finalized',
                                before,
                                limit: SIGNATURES_PER_PAGE,
                            })
                            .send({ abortSignal }),
                    `Failed to read the transactions of ${address}.`
                ).pipe(
                    switchMap((newestFirst) =>
                        from(newestFirst.filter(({ err }) => err === null)).pipe(
                            concatMap((entry) => transactionLogsOf$(rpc, entry)),
                            map((transaction) => bridgeUpdateOf(transaction, programAddress)),
                            filter((update): update is BridgeUpdate => update !== undefined),
                            take(count - found.length),
                            toArray(),
                            map((more) => ({
                                found: [...found, ...more],
                                before: newestFirst.at(-1)?.signature ?? before,
                                historyEnded: newestFirst.length < SIGNATURES_PER_PAGE,
                            }))
                        )
                    )
                );
            return page$(undefined, []).pipe(
                expand((page) =>
                    page.found.length >= count || page.historyEnded ? EMPTY : page$(page.before, page.found)
                ),
                last(),
                map(({ found }) => ({ updates: [...found].reverse(), historyEnded: found.length < count }))
            );
        })
    );

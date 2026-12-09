import { define, type StateUnion } from '@yaw-rx/ystate';
import { readThroughConnectionsOf } from '../../../connection/operations/readThroughConnections.js';

const noAccount: string | undefined = undefined;

/**
 * The account the user's wallet shares with the app, read through the
 * wallet alone (`readThroughConnectionsOf` with `needs` naming the wallet):
 * `eth_accounts`, which never prompts the user, read again on the wallet's
 * `accountsChanged` and each time an ask to share one ends
 * (`WalletAccountShareGraph`). `account` is `undefined` while none is
 * shared; a wallet that is not `ready` is `waitingForConnectionWhile…`,
 * waiting on it.
 */
export const WalletAccountGraph = define(readThroughConnectionsOf({ account: noAccount }));

/** The wallet account's state: a node of the graph and its data. */
export type WalletAccountState = StateUnion<typeof WalletAccountGraph.nodes>;

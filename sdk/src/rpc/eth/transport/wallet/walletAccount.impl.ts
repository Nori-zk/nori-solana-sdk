import { BrowserProvider } from 'ethers';
import { distinctUntilChanged, filter, map, merge, ReplaySubject, skip, switchMap, throwError } from 'rxjs';
import { type ChainConnections, walletEventsOf$ } from '../../../connection/connections.js';
import { dueOn, type ReadRetryBackoff, startReadThroughConnectionsMachine } from '../../../connection/operations/readThroughConnections.impl.js';
import { type StartedMachine } from '../../../../utils/machines.js';
import { eip1193Event$ } from '../../eip1193.js';
import { NoWalletConfiguredError } from '../../errors.js';
import { ethRpcRead$ } from '../../ethRpcRead.js';
import { WalletAccountGraph, type WalletAccountState } from './walletAccount.js';
import { createWalletAccountShareMachine } from './walletAccountShare.impl.js';
import { isNode } from '@yaw-rx/ystate/selectors';

/**
 * Starts reading the account the user's Ethereum wallet shares, through the
 * wallet alone, and reading it again on the wallet's `accountsChanged` and
 * each time an ask to share one ends. It owns the wallet's permission prompt
 * (`WalletAccountShareGraph`), gated on this read: offered while the wallet
 * shares no account.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param backoff How long a failed read waits before reading again.
 * @returns The running machine; `current` carries `account`. Its controls and members:
 *   - `share`: the permission prompt machine; its state shows an ask and why the last one failed.
 *   - `shareAccount()`: asks the user to share an account, while none is shared or after a decline.
 *   - `retry()`: reads again now, without waiting, while failed.
 *   - `close()`: moves the machine to `closed`, and stops the permission prompt machine.
 */
export function createWalletAccountMachine(connections: ChainConnections, backoff: ReadRetryBackoff = {}) {
    const accountsChanged$ = walletEventsOf$(connections.ethereum).pipe(
        switchMap((events) => eip1193Event$(events, 'accountsChanged'))
    );
    // The read, once started: the permission prompt is offered while it shows no account.
    const read$ = new ReplaySubject<StartedMachine<WalletAccountState>>(1);
    const share = createWalletAccountShareMachine(connections, {
        accountsChanged$,
        noAccountShared$: read$.pipe(
            switchMap((read) => read.state$),
            map((state) => state.node === 'current' && state.data.account === undefined),
            distinctUntilChanged()
        ),
    });

    const read = startReadThroughConnectionsMachine(WalletAccountGraph, {
        connections,
        // The wallet transport's provider is an ethers `BrowserProvider` over the wallet.
        read: (clients) =>
            clients
                .transport((provider) =>
                    provider instanceof BrowserProvider
                        ? ethRpcRead$<string[]>(() => provider.send('eth_accounts', []), "Failed to read the wallet's accounts.")
                        : throwError(() => new NoWalletConfiguredError())
                )
                .pipe(map(([account]) => ({ account }))),
        // Each ask that ends, whichever way, may have changed what the wallet shares.
        refreshOn: () => dueOn(merge(accountsChanged$, share.state$.pipe(filter(isNode('notAsking')), skip(1)))),
        needs: ['ethereum.wallet'],
        backoff,
        owns: [share],
    });
    read$.next(read);

    return Object.assign(read, { share, shareAccount: () => share.shareAccount() });
}

/** A running wallet account machine, with `share`, `shareAccount()`, `retry()` and `close()`. */
export type WalletAccount = ReturnType<typeof createWalletAccountMachine>;

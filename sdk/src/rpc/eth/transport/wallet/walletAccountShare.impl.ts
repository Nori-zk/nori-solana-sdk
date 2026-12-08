import { type RunningMachine } from '@yaw-rx/ystate';
import { nodeOnEntry$, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';
import { catchError, defer, filter, map, NEVER, type Observable, of, ReplaySubject, Subject, switchMap, take, withLatestFrom } from 'rxjs';
import { type ChainConnections, walletProviderOf$ } from '../../../connection/connections.js';
import { SERVING_NODES } from '../../../connection/connection.js';
import { type RequestResult } from '../../../connection/transport/http/grants.js';
import { type StartedMachine, currentNode$ } from '../../../../utils/machines.js';
import { messageOf } from '../../../../utils/messageOf.js';
import { requestErrorCode, USER_REJECTED_REQUEST } from '../../eip1193.js';
import { WalletAccountShareGraph, type WalletAccountShareState } from './walletAccountShare.js';

/** How one ask to share an account came back: the wallet's answer, or what it failed with. */
type ShareResult = RequestResult<unknown>;

/**
 * Whether the user declined to share an account.
 *
 * @param result How the ask came back.
 * @returns `true` when it was declined.
 */
const isDeclined = (result: ShareResult): result is { failed: unknown } =>
    'failed' in result && requestErrorCode(result.failed) === USER_REJECTED_REQUEST;

/** What the share is given from outside: the wallet's account changes, and whether the wallet shares an account. */
export interface WalletAccountShareSources {
    /** The wallet's `accountsChanged` events. */
    accountsChanged$: Observable<unknown>;
    /** Whether the wallet shares no account, as the wallet account machine reads it, as it changes. */
    noAccountShared$: Observable<boolean>;
}

/**
 * Starts the wallet's permission prompt for sharing an account
 * (`WalletAccountShareGraph`), in `notAsking`.
 *
 * @param connections The Ethereum and Solana chains, with their running connectivity machines.
 * @param sources The wallet's account changes, and whether it shares an account.
 * @returns The running machine. Its controls:
 *   - `shareAccount()`: asks the user to share an account, while none is shared or after a decline.
 *   - `close()`: stops the machine.
 */
export function createWalletAccountShareMachine(connections: ChainConnections, sources: WalletAccountShareSources) {
    const { accountsChanged$, noAccountShared$ } = sources;
    const shareAccount$ = new Subject<void>();
    // The wallet stops serving: `overwhelmed` still serves, at the rate its grants allow.
    const walletLeftReady$ = (connections.ethereum.wallet.connection?.state$ ?? NEVER).pipe(
        filter(({ node }) => !SERVING_NODES.includes(node))
    );
    const started$ = new ReplaySubject<StartedMachine<WalletAccountShareState>>(1);
    const running$ = new ReplaySubject<RunningMachine>(1);
    const state$ = currentNode$(started$);

    // One `eth_requestAccounts` per entry into `askingToShareAccount`, on this machine's turn.
    const shareResult$ = runOnceOnEntry$(
        state$,
        'askingToShareAccount',
        (): Observable<ShareResult> =>
            running$.pipe(
                take(1),
                switchMap((machine) => walletProviderOf$(connections.ethereum, machine)),
                take(1),
                switchMap((provider) => defer(() => provider.request({ method: 'eth_requestAccounts' }))),
                map((accounts): ShareResult => ({ answered: accounts })),
                catchError((error: unknown) => of<ShareResult>({ failed: error }))
            )
    );
    const enter = <TData>(data: TData) => data;
    // What every node holds, kept when the ask ends without an answer of its own.
    const keep = (_event: unknown, _dest: unknown, source: { lastShareError: string }) => ({ lastShareError: source.lastShareError });

    const machine = WalletAccountShareGraph.implement({
        // Offered from `notAsking` while the wallet shares no account, and after a decline.
        shareAccount: {
            $: () =>
                nodeOnEntry$(state$).pipe(
                    switchMap(({ node, data }) =>
                        node === 'shareDeclined'
                            ? shareAccount$.pipe(map(() => data))
                            : shareAccount$.pipe(
                                  withLatestFrom(noAccountShared$),
                                  filter(([, noAccountShared]) => noAccountShared),
                                  map(() => data)
                              )
                    )
                ),
            next: enter,
        },
        // The wallet answered: the account is shared, with no error.
        shareAccepted: {
            $: () => shareResult$.pipe(filter((result) => 'answered' in result)),
            next: () => ({ lastShareError: '' }),
        },
        shareDeclined: {
            $: () => shareResult$.pipe(filter(isDeclined)),
            next: keep,
        },
        // Any other failure, with the wallet's error.
        shareRequestFailed: {
            $: () =>
                shareResult$.pipe(
                    filter((result): result is { failed: unknown } => 'failed' in result && !isDeclined(result))
                ),
            next: ({ failed }) => ({ lastShareError: messageOf(failed) || 'The wallet failed the request.' }),
        },
        accountsChanged: { $: () => accountsChanged$, next: keep },
        walletLeftReady: { $: () => walletLeftReady$, next: keep },
    })
        .close()
        .start('notAsking', undefined, { notAsking: { lastShareError: '' } });
    started$.next(machine);
    running$.next(machine);

    return Object.assign(machine, {
        shareAccount: () => shareAccount$.next(),
        close: () => machine.stop(),
    });
}

/** A running wallet account share machine, with `shareAccount()` and `close()`. */
export type WalletAccountShare = ReturnType<typeof createWalletAccountShareMachine>;

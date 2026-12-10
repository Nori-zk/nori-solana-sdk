import { type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import { nodeOnEntry$, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';
import { catchError, filter, map, type Observable, of, ReplaySubject, Subject, switchMap, take, withLatestFrom } from 'rxjs';
import { type RequestResult } from '../http/grants.js';
import { currentNode$ } from '../../../../utils/machines.js';
import { messageOf } from '../../../../utils/messageOf.js';
import { requestErrorCode, USER_REJECTED_REQUEST } from '../../../eth/eip1193.js';
import { WalletAccountShareGraph } from './walletAccountShare.js';

/** How one ask to share an account came back: the wallet's answer, or what it failed with. */
type ShareResult = RequestResult<unknown>;

/**
 * Whether the user declined to share an account: the wallet's user-rejected error, code 4001, on both chains.
 *
 * @param result How the ask came back.
 * @returns `true` when it was declined.
 */
const isDeclined = (result: ShareResult): result is { failed: unknown } =>
    'failed' in result && requestErrorCode(result.failed) === USER_REJECTED_REQUEST;

/** What the share is given from the wallet: its ask, its account changes, and its connection. */
export interface WalletAccountShareSources {
    /**
     * One ask of the wallet in use to share an account, on the subscriber's turn: `eth_requestAccounts` for an
     * Ethereum wallet, `standard:connect` for a Solana wallet. Its answer once, or its error.
     */
    askToShare$: (subscriber: RunningMachine) => Observable<unknown>;
    /** The wallet in use's accounts changing. */
    accountsChanged$: Observable<unknown>;
    /** Whether the wallet in use shares no account, from its `account$`, as it changes. */
    noAccountShared$: Observable<boolean>;
    /** The wallet's connection leaving the nodes that serve requests. */
    walletLeftReady$: Observable<unknown>;
}

/**
 * Starts asking the wallet in use to share an account (`WalletAccountShareGraph`), in `notAsking`: one ask per entry
 * into `askingToShareAccount`.
 *
 * @param sources The wallet's ask, its account changes, whether it shares an account, and its connection.
 * @returns The running machine. Its controls:
 *   - `shareAccount()`: asks the user to share an account, while none is shared or after a decline.
 *   - `stop()`: stops the machine.
 */
export function createWalletAccountShareMachine(sources: WalletAccountShareSources) {
    const { accountsChanged$, noAccountShared$, walletLeftReady$ } = sources;
    const shareAccount$ = new Subject<void>();
    const started$ = new ReplaySubject<RunningMachineSet<typeof WalletAccountShareGraph.nodes, typeof WalletAccountShareGraph.edges>>(1);
    const state$ = currentNode$(started$);

    // One ask per entry into `askingToShareAccount`, on this machine's turn.
    const shareResult$ = runOnceOnEntry$(
        state$,
        'askingToShareAccount',
        (): Observable<ShareResult> =>
            started$.pipe(
                take(1),
                switchMap((machine) => sources.askToShare$(machine)),
                take(1),
                map((answer): ShareResult => ({ answered: answer })),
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

    return Object.assign(machine, {
        shareAccount: () => shareAccount$.next(),
    });
}

/** A running wallet account share machine, with `shareAccount()` and `stop()`. */
export type WalletAccountShare = ReturnType<typeof createWalletAccountShareMachine>;

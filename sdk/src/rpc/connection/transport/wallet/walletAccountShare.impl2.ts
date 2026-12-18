import { type RunningMachine, type RunningMachineSet } from '@yaw-rx/ystate';
import { nodeOnEntry$, runOnceOnEntry$ } from '@yaw-rx/ystate/selectors';
import { catchError, filter, map, type Observable, of, ReplaySubject, Subject, switchMap, take, withLatestFrom } from 'rxjs';
import { type RequestFailed, type RequestResult } from '../http/grants2.js';
import { currentNode$ } from '../../../../utils/machines.js';
import { messageOf } from '../../../../utils/messageOf.js';
import { WalletAccountShareGraph } from './walletAccountShare2.js';

/**
 * What the share is given from the wallet: its ask, its account changes, and its connection.
 *
 * @template TAnswer The wallet's answer to an ask.
 * @template TAccountsChanged What the wallet sends when its accounts change.
 * @template TWalletLeftReady What the wallet's connection gives when it leaves the nodes that serve requests.
 */
export interface WalletAccountShareSources<TAnswer, TAccountsChanged, TWalletLeftReady> {
    /**
     * One ask of the wallet in use to share an account, on the tenant machine's turn, as its module asks for it. Its
     * answer once, or its error.
     */
    askToShare$: (tenantMachine: RunningMachine) => Observable<TAnswer>;
    /** Whether a failed ask is the user declining to share an account: the wallet's user-rejected error, code 4001. */
    isDeclined: (failed: RequestFailed) => boolean;
    /** The wallet in use's accounts changing. */
    accountsChanged$: Observable<TAccountsChanged>;
    /** Whether the wallet in use shares no account, from its `account$`, as it changes. */
    noAccountShared$: Observable<boolean>;
    /** The wallet's connection leaving the nodes that serve requests. */
    walletLeftReady$: Observable<TWalletLeftReady>;
}

/** A running wallet account share machine, with `shareAccount()` and `stop()`. */
export interface WalletAccountShare
    extends RunningMachineSet<typeof WalletAccountShareGraph.nodes, typeof WalletAccountShareGraph.edges> {
    /** Asks the user to share an account, while none is shared or after a decline. */
    shareAccount: () => void;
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
export function createWalletAccountShareMachine<TAnswer, TAccountsChanged, TWalletLeftReady>(
    sources: WalletAccountShareSources<TAnswer, TAccountsChanged, TWalletLeftReady>
): WalletAccountShare {
    const { accountsChanged$, noAccountShared$, walletLeftReady$ } = sources;
    const shareAccount$ = new Subject<void>();
    const started$ = new ReplaySubject<RunningMachineSet<typeof WalletAccountShareGraph.nodes, typeof WalletAccountShareGraph.edges>>(1);
    const state$ = currentNode$(started$);

    /**
     * Whether the user declined to share an account: the wallet's user-rejected error, code 4001.
     *
     * @param result How the ask came back.
     * @returns `true` when it was declined.
     */
    const isDeclined = (result: RequestResult<TAnswer>) => 'failed' in result && sources.isDeclined(result);

    // One ask per entry into `askingToShareAccount`, on this machine's turn.
    const shareResult$ = runOnceOnEntry$(
        state$,
        'askingToShareAccount',
        (): Observable<RequestResult<TAnswer>> =>
            started$.pipe(
                take(1),
                switchMap((tenantMachine) => sources.askToShare$(tenantMachine)),
                take(1),
                map((answer) => ({ answered: answer })),
                catchError((error: unknown) => of({ failed: error }))
            )
    );
    const enter = <TData>(data: TData) => data;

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
        // Declined: why the last ask failed is kept.
        shareDeclined: {
            $: () => shareResult$.pipe(filter(isDeclined)),
            next: (_declined, _dest, { lastShareError }) => ({ lastShareError }),
        },
        // Any other failure, with the wallet's error.
        shareRequestFailed: {
            $: () =>
                shareResult$.pipe(
                    filter((result) => 'failed' in result),
                    filter((result) => !isDeclined(result))
                ),
            next: ({ failed }) => ({ lastShareError: messageOf(failed) || 'The wallet failed the request.' }),
        },
        // The ask ends without an answer of its own: why the last ask failed is kept.
        accountsChanged: { $: () => accountsChanged$, next: (_accounts, _dest, { lastShareError }) => ({ lastShareError }) },
        walletLeftReady: { $: () => walletLeftReady$, next: (_left, _dest, { lastShareError }) => ({ lastShareError }) },
    })
        .close()
        .start('notAsking', undefined, { notAsking: { lastShareError: '' } });
    started$.next(machine);

    return Object.assign(machine, {
        shareAccount: () => shareAccount$.next(),
    });
}

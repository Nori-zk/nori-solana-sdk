import 'dotenv/config';
import { readFileSync } from 'node:fs';
import { createKeyPairSignerFromBytes } from '@solana/kit';
import { Wallet } from 'ethers';
import {
    distinctUntilChanged,
    filter,
    firstValueFrom,
    map,
    merge,
    type Observable,
    shareReplay,
    switchMap,
    take,
    takeWhile,
    tap,
    throwError,
    timeout,
    toArray,
} from 'rxjs';
import { createBridgeStateMachine } from '../../bridgeState/bridgeState.impl.js';
import { createFinalizedBlockMachine } from '../../bridgeState/finalizedBlock.impl.js';
import { ETHEREUM_NETWORKS, type EthereumNetwork } from '../../chains/ethereum.const.js';
import { SOLANA_NETWORKS, type SolanaNetwork } from '../../chains/solana.const.js';
import { createBridgeStateMachine as createBridgeStateAccountMachine } from '../../proofQueue/bridgeState.impl.js';
import { createCommittedProofQueueBatchesMachine } from '../../proofQueue/committedProofQueueBatches.impl.js';
import { createConnections } from '../../rpc/connection/connections.js';
import { createSignerTransactionMachine } from '../../rpc/connection/operations/transactions/transaction.impl.js';
import { createSolanaSignerTransactionMachine } from '../../rpc/connection/operations/transactions/solanaTransaction.impl.js';
import { lockCall$ } from '../../rpc/eth/tokenBridgeCalls.js';
import { mintCall$ } from '../../rpc/solana/tokenBridgeInstructions.js';
import { DepositGraph } from '../../tokenBridge/deposit.js';
import { createDepositMachine } from '../../tokenBridge/deposit.impl.js';
import { createMintedSoFarMachine } from '../../tokenBridge/mintedSoFar.impl.js';
import { createTokenBalanceMachine } from '../../tokenBridge/tokenBalance.impl.js';
import { waitForNode, waitForState } from '../testUtils.js';
import { isNode } from '@yaw-rx/ystate/selectors';
import { type NodeData, type StateUnion } from '@yaw-rx/ystate';

/**
 * The deployment and the keys it runs with, from the environment, as the
 * Ethereum deploy reads them (`ethereum/.env.nori-eth-token-bridge.example`).
 *
 * @param name The variable.
 * @returns Its value.
 */
function env(name: string): string {
    const value = process.env[name];
    if (value === undefined || value === '') throw new Error(`${name} is not set.`);
    return value;
}

/**
 * Whether a name is one of the Ethereum networks the sdk knows.
 *
 * @param name The name.
 * @returns `true` for a key of `ETHEREUM_NETWORKS`.
 */
const isEthereumNetwork = (name: string): name is EthereumNetwork => name in ETHEREUM_NETWORKS;

/**
 * Whether a name is one of the Solana networks the sdk knows.
 *
 * @param name The name.
 * @returns `true` for a key of `SOLANA_NETWORKS`.
 */
const isSolanaNetwork = (name: string): name is SolanaNetwork => name in SOLANA_NETWORKS;

/**
 * A node's data as the run's output shows it: its plain values, with bigints written out, leaving out the objects,
 * arrays and streams it holds (a transaction's call, its instructions, a receipt).
 *
 * @param key The value's key; the empty key is the data itself.
 * @param value The value.
 * @returns The value as shown, or `undefined` to leave it out.
 */
const plainValues = (key: string, value: unknown): unknown =>
    key === ''
        ? value
        : typeof value === 'bigint'
          ? value.toString()
          : typeof value === 'object' || typeof value === 'function'
            ? undefined
            : value;

/**
 * A machine's progress as lines of the run's output: its node and the plain values of the node's data, each time
 * either changes. A read machine's refreshing node is left out, so a refresh that changes nothing prints nothing.
 *
 * @param name The machine's name on each line.
 * @param state$ The machine's states.
 * @returns Each line.
 */
const progress$ = <TNodes extends Record<string, NodeData>>(name: string, state$: Observable<StateUnion<TNodes>>) =>
    state$.pipe(
        filter((state) => state.node !== 'refreshing'),
        map((state) => `${name}: ${state.node} ${JSON.stringify(state.data, plainValues)}`),
        distinctUntilChanged()
    );

/** Ether locked by each run: 0.001 ETH, the token bridge's minimum lock (`MIN_LOCK_AMOUNT_WEI`). */
const LOCK_WEI = 1_000_000_000_000_000n;

/** A step on a chain: a block or slot to land in, and a little more for the reads following it. */
const STEP_MS = 5 * 60_000;

/** The token deposit proven: Ethereum finalizes the lock's block, Nori proves it, and the proof lands on Solana. */
const PROOF_MS = 90 * 60_000;

/** Every machine and the connections a run opened, closed after it whether it passed or failed. */
const closers: (() => void)[] = [];

afterEach(() => {
    for (const close of closers.splice(0).reverse()) close();
});

describe('a token deposit from Ethereum to Solana', () => {
    test(
        'a lock on the token bridge walks its token deposit along the deposit graph to minted, its recipient minting it from the deposit\'s witness',
        async () => {
            const network = env('ETH_NETWORK');
            if (!isEthereumNetwork(network)) {
                throw new Error(`ETH_NETWORK is ${network}, not one of ${Object.keys(ETHEREUM_NETWORKS).join(', ')}.`);
            }
            const solanaNetwork = env('SOLANA_NETWORK');
            if (!isSolanaNetwork(solanaNetwork)) {
                throw new Error(`SOLANA_NETWORK is ${solanaNetwork}, not one of ${Object.keys(SOLANA_NETWORKS).join(', ')}.`);
            }
            // The Solana network through SOLANA_RPC_NETWORK_URL when it is set, otherwise through its public RPC.
            const solanaRpcUrl = process.env.SOLANA_RPC_NETWORK_URL;
            const connections = createConnections({
                ethereum: { expectedChainId: ETHEREUM_NETWORKS[network].chainId, http: { rpcUrls: [env('ETH_RPC_URL')] } },
                solana:
                    solanaRpcUrl === undefined || solanaRpcUrl === ''
                        ? { cluster: solanaNetwork }
                        : { cluster: solanaNetwork, http: { rpcUrls: [solanaRpcUrl] } },
            });
            closers.push(() => connections.close());
            const ethTokenBridgeAddress = env('NORI_ETH_TOKEN_BRIDGE_ADDRESS');
            const proofQueueAddress = env('NORI_ETH_PROOF_QUEUE_ADDRESS');
            const privateKey = env('ETH_PRIVATE_KEY');
            const ethereumSigner = new Wallet(privateKey.startsWith('0x') ? privateKey : `0x${privateKey}`);
            const recipient = await createKeyPairSignerFromBytes(
                Uint8Array.from(JSON.parse(readFileSync(env('SOLANA_PAYER_KEYPAIR_PATH'), 'utf8')) as number[])
            );

            // The machines an app starts once, which a token deposit observes.
            const bridgeStateAccount = createBridgeStateAccountMachine(connections);
            closers.push(() => bridgeStateAccount.stop());
            const finalizedBlock = createFinalizedBlockMachine(connections);
            closers.push(() => finalizedBlock.stop());
            const bridgeState = createBridgeStateMachine(connections, { bridgeStateAccount, finalizedBlock }, ETHEREUM_NETWORKS[network]);
            closers.push(() => bridgeState.stop());
            const mintedSoFar = createMintedSoFarMachine(connections, recipient.address);
            closers.push(() => mintedSoFar.stop());
            const balance = createTokenBalanceMachine(connections, recipient.address);
            closers.push(() => balance.stop());

            // Before this run's lock: the batches committed so far, which cannot hold its request, and what the
            // recipient minted and holds.
            const { bridgeState: before } = (await waitForNode(bridgeStateAccount, 'current', STEP_MS)).data;
            const committedBatches = createCommittedProofQueueBatchesMachine(connections, before.proofQueueBatchCount);
            closers.push(() => committedBatches.stop());
            const mintedBefore = (await waitForNode(mintedSoFar, 'current', STEP_MS)).data.minted ?? 0n;
            const balanceBefore = (await waitForNode(balance, 'current', STEP_MS)).data.balance ?? 0n;

            // The lock on Ethereum, for the recipient.
            const lock$ = lockCall$(ethTokenBridgeAddress, recipient.address, LOCK_WEI).pipe(
                map((call) => createSignerTransactionMachine(connections, ethereumSigner, call)),
                tap((lock) => closers.push(() => lock.stop())),
                shareReplay(1)
            );

            // The token deposit, followed from the lock's transaction once it is sent.
            const deposit$ = lock$.pipe(
                switchMap((lock) => lock.state$),
                filter(isNode('sent')),
                take(1),
                map(({ data }) =>
                    createDepositMachine(
                        connections,
                        { bridgeState, finalizedBlock, committedBatches, mintedSoFar },
                        { lockTransactionHash: data.transactionHash, recipient: recipient.address },
                        { proofQueueAddress }
                    )
                ),
                tap((deposit) => closers.push(() => deposit.stop())),
                shareReplay(1)
            );

            // The token deposit's verified witness, once it is read.
            const verifiedWitness$ = deposit$.pipe(
                switchMap((deposit) => deposit.witnessMachine$),
                switchMap((witness) => witness.state$),
                filter(isNode('current')),
                map(({ data }) => ({ verifiedWitness: data.verifiedWitness, proofQueueBatchAddress: data.proofAvailable.proofQueueBatchAddress })),
                filter(({ verifiedWitness }) => verifiedWitness !== undefined),
                take(1),
                shareReplay(1)
            );

            // The mint on Solana, from the deposit's verified witness once the deposit is proved on Solana.
            const mint$ = deposit$.pipe(
                switchMap((deposit) => deposit.state$),
                filter(isNode('provedOnSolana')),
                take(1),
                switchMap(() => verifiedWitness$),
                switchMap(({ verifiedWitness, proofQueueBatchAddress }) => mintCall$(recipient, verifiedWitness, proofQueueBatchAddress)),
                map((instruction) => createSolanaSignerTransactionMachine(connections, recipient, [instruction], { commitment: 'confirmed' })),
                tap((mint) => closers.push(() => mint.stop())),
                shareReplay(1)
            );

            const lockReceiptState$ = lock$.pipe(
                switchMap((lock) => lock.receipt$),
                switchMap((receipt) => receipt.state$)
            );
            const mintReceiptState$ = mint$.pipe(
                switchMap((mint) => mint.receipt$),
                switchMap((receipt) => receipt.state$)
            );

            // The run's progress, one line per change of each machine it follows, with the minutes since it started.
            const startedAt = Date.now();
            const progress = merge(
                progress$('bridge', bridgeState.state$),
                progress$('finalized block', finalizedBlock.state$),
                lock$.pipe(switchMap((lock) => progress$('lock', lock.state$))),
                lock$.pipe(
                    switchMap((lock) => lock.receipt$),
                    switchMap((receipt) => progress$('lock receipt', receipt.state$))
                ),
                deposit$.pipe(switchMap((deposit) => progress$('deposit', deposit.state$))),
                mint$.pipe(switchMap((mint) => progress$('mint', mint.state$))),
                mint$.pipe(
                    switchMap((mint) => mint.receipt$),
                    switchMap((receipt) => progress$('mint receipt', receipt.state$))
                ),
                progress$('balance', balance.state$)
            ).subscribe((line) => console.log(`[${((Date.now() - startedAt) / 60_000).toFixed(1)} min] ${line}`));
            closers.push(() => progress.unsubscribe());

            // Any way the run can no longer succeed, as an error naming it, the moment it happens.
            const failed$: Observable<never> = merge(
                lock$.pipe(
                    switchMap((lock) => lock.state$),
                    map((state) =>
                        state.node === 'declined'
                            ? 'The lock was declined.'
                            : state.node === 'refused'
                              ? `The token bridge refused the lock: ${state.data.errorName}.`
                              : state.node === 'sendFailed'
                                ? `The lock failed to send: ${state.data.error}.`
                                : undefined
                    )
                ),
                lockReceiptState$.pipe(
                    map((state) =>
                        state.node === 'reverted'
                            ? 'The lock reverted.'
                            : state.node === 'replaced'
                              ? 'The lock was replaced by another transaction.'
                              : undefined
                    )
                ),
                mint$.pipe(
                    switchMap((mint) => mint.state$),
                    map((state) =>
                        state.node === 'declined'
                            ? 'The mint was declined.'
                            : state.node === 'refused'
                              ? `The program refused the mint: ${state.data.errorName}.`
                              : state.node === 'sendFailed'
                                ? `The mint failed to send: ${state.data.error}.`
                                : undefined
                    )
                ),
                mintReceiptState$.pipe(
                    map((state) =>
                        state.node === 'reverted'
                            ? `The mint reverted: ${state.data.errorName}.`
                            : state.node === 'expired'
                              ? 'The mint expired before it landed.'
                              : undefined
                    )
                )
            ).pipe(
                filter((reason) => reason !== undefined),
                take(1),
                switchMap((reason) => throwError(() => new Error(reason)))
            );

            // Followed before anything is sent, each ended by the first failure: the deposit's walk until minted,
            // how each receipt ends, and the verified locked amount.
            const walk = firstValueFrom(
                merge(
                    deposit$.pipe(
                        switchMap((deposit) => deposit.state$),
                        takeWhile((state) => state.node !== 'minted', true),
                        map(({ node }) => node),
                        toArray()
                    ),
                    failed$
                ).pipe(timeout(PROOF_MS + 4 * STEP_MS))
            );
            const lockConfirmed = firstValueFrom(
                merge(lockReceiptState$.pipe(filter(isNode('confirmed'))), failed$).pipe(timeout(2 * STEP_MS))
            );
            const mintConfirmed = firstValueFrom(
                merge(mintReceiptState$.pipe(filter(isNode('confirmed'))), failed$).pipe(timeout(PROOF_MS + 4 * STEP_MS))
            );
            const lockedSoFar = firstValueFrom(
                merge(verifiedWitness$.pipe(map(({ verifiedWitness }) => verifiedWitness.value.value)), failed$).pipe(
                    timeout(PROOF_MS + 4 * STEP_MS)
                )
            );

            // Each transaction is sent once it is ready.
            const sending = merge(
                lock$.pipe(switchMap((lock) => lock.state$.pipe(filter(isNode('ready')), take(1), map(() => lock)))),
                mint$.pipe(switchMap((mint) => mint.state$.pipe(filter(isNode('ready')), take(1), map(() => mint))))
            ).subscribe((transaction) => transaction.send());
            closers.push(() => sending.unsubscribe());

            await lockConfirmed;

            // The deposit walked the graph: each move is one of its edges, ending at minted.
            const nodes = await walk;
            expect(nodes.at(-1)).toBe('minted');
            const edges = Object.values(DepositGraph.edges);
            nodes.slice(1).forEach((to, index) => {
                const from = nodes[index];
                expect(edges.some((edge) => edge.from === from && edge.to === to)).toBe(true);
            });

            // Its mint confirmed, and the tokens reached the recipient's token account.
            await mintConfirmed;
            const locked = await lockedSoFar;
            expect(locked).toBeGreaterThan(mintedBefore);
            await waitForState(
                balance,
                (state) => state.node === 'current' && state.data.balance === balanceBefore + locked - mintedBefore,
                STEP_MS
            );
        },
        PROOF_MS + 8 * STEP_MS
    );
});

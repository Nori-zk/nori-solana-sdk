/**
 * The Ethereum networks, by name: each one's chain id (`eth_chainId`), its
 * beacon chain's genesis time (unix seconds), and its slot timing.
 */
export const ETHEREUM_NETWORKS = {
    mainnet: { chainId: 1n, beaconGenesisTime: 1606824023, secondsPerSlot: 12, slotsPerEpoch: 32 },
    sepolia: { chainId: 11155111n, beaconGenesisTime: 1655733600, secondsPerSlot: 12, slotsPerEpoch: 32 },
} as const;

/** An Ethereum network's name. */
export type EthereumNetwork = keyof typeof ETHEREUM_NETWORKS;

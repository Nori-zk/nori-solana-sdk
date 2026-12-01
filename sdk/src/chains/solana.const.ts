/** The Solana networks, by name: each one's genesis hash (`getGenesisHash`). */
export const SOLANA_NETWORKS = {
    mainnet: { genesisHash: '5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d' },
    devnet: { genesisHash: 'EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG' },
    testnet: { genesisHash: '4uhcVJyU9pJkvQyS88uRDiswHXSCkY3zQawwpjk2NsNY' },
} as const;

/** A Solana network's name. */
export type SolanaNetwork = keyof typeof SOLANA_NETWORKS;

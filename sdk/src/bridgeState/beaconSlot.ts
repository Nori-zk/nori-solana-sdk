/**
 * The beacon slot an Ethereum block was produced in: every slot starts
 * `secondsPerSlot` after the one before it, from the beacon chain's genesis.
 *
 * @param timestamp The block's timestamp, in unix seconds.
 * @param network The network's beacon genesis time (unix seconds) and slot time.
 * @returns The slot.
 */
export const beaconSlotOf = (
    timestamp: number,
    network: { beaconGenesisTime: number; secondsPerSlot: number }
): bigint => BigInt(Math.floor((timestamp - network.beaconGenesisTime) / network.secondsPerSlot));

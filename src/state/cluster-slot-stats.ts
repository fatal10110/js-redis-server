/** What Valkey's `slotStat` counts for a slot, beyond its keys. */
export type ClusterSlotUsage = {
  cpuUsec: number
  networkBytesIn: number
  networkBytesOut: number
}

/**
 * The client command being accounted (`server.current_client`): the slot it
 * counts for (`c->slot`, -1 for none), and whether it is an EXEC whose reply
 * is being written, command by command.
 */
export type ClusterSlotStatsCaller = { slot: number; replying: boolean }

/**
 * A node's per-slot counters (`server.cluster->slot_stats`, Valkey 8.0+),
 * which CLUSTER SLOT-STATS reports while `cluster-slot-stats-enabled` is on.
 */
export class ClusterSlotStats {
  /** `cluster-slot-stats-enabled`; the counters stay when it is turned off. */
  enabled = false
  /** The command whose nested ones (EXEC's queue, a script's calls) run now. */
  caller?: ClusterSlotStatsCaller
  private readonly usage = new Map<number, ClusterSlotUsage>()

  get(slot: number): Readonly<ClusterSlotUsage> {
    return this.usage.get(slot) ?? newUsage()
  }

  /** Count `amount` for `slot`; nothing while disabled or without a slot. */
  add(slot: number, amount: Partial<ClusterSlotUsage>): void {
    if (!this.enabled || slot < 0) {
      return
    }
    let usage = this.usage.get(slot)
    if (!usage) {
      usage = newUsage()
      this.usage.set(slot, usage)
    }
    usage.cpuUsec += amount.cpuUsec ?? 0
    usage.networkBytesIn += amount.networkBytesIn ?? 0
    usage.networkBytesOut += amount.networkBytesOut ?? 0
  }

  /** `clusterSlotStatReset`: the slot was added to or taken from a node. */
  reset(slot: number): void {
    this.usage.delete(slot)
  }

  /** `clusterSlotStatResetAll`, for CONFIG RESETSTAT. */
  resetAll(): void {
    this.usage.clear()
  }
}

function newUsage(): ClusterSlotUsage {
  return { cpuUsec: 0, networkBytesIn: 0, networkBytesOut: 0 }
}

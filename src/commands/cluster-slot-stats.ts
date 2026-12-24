import { asciiLowerCase, equalsAscii } from '../core/ascii-case'
import { errors, RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import { subcommandSyntaxError } from '../core/subcommand-errors'
import {
  keyHashSlot,
  REDIS_CLUSTER_SLOT_COUNT,
  type RedisServerState,
} from '../state'
import { parseClusterSlot } from './cluster-slot'
import { parseInt64InRange } from './helpers'

type Metric = 'key-count' | keyof typeof USAGE_METRICS

/** The metrics of `cluster-slot-stats-enabled yes`, in reply order. */
const USAGE_METRICS = {
  'cpu-usec': 'cpuUsec',
  'network-bytes-in': 'networkBytesIn',
  'network-bytes-out': 'networkBytesOut',
} as const

/**
 * CLUSTER SLOT-STATS SLOTSRANGE `<start>` `<end>` | ORDERBY `<metric>`
 * [LIMIT `<n>`] [ASC|DESC] (valkey@9.0.0 cluster_slot_stats.c:263, the same in
 * 8.0.0): the slots of this node's shard and what they hold and used.
 */
export function clusterSlotStats(
  subcommand: Buffer,
  rest: readonly Buffer[],
  server: RedisServerState,
): RedisResult {
  if (rest.length === 3 && equalsAscii(rest[0], 'slotsrange')) {
    const start = parseClusterSlot(rest[1])
    const end = parseClusterSlot(rest[2])
    if (start > end) {
      throw new RedisCommandError(
        `Start slot number ${start} is greater than end slot number ${end}`,
      )
    }
    const slots = shardSlots(server).filter(
      slot => slot >= start && slot <= end,
    )
    return slotStatsReply(slots, server, countKeys(server))
  }

  if (rest.length >= 2 && equalsAscii(rest[0], 'orderby')) {
    const metric = parseMetric(rest[1], server)
    const { limit, ascending } = parseOrderOptions(rest.slice(2))
    const keyCounts = countKeys(server)
    const stat = (slot: number) => metricOf(metric, slot, server, keyCounts)
    const sign = ascending ? 1 : -1
    const slots = shardSlots(server)
      .map(slot => ({ slot, stat: stat(slot) }))
      .sort((a, b) => sign * (a.stat - b.stat) || a.slot - b.slot)
      .slice(0, limit)
      .map(({ slot }) => slot)
    return slotStatsReply(slots, server, keyCounts)
  }

  throw subcommandSyntaxError('CLUSTER', subcommand, server.profile)
}

function parseMetric(token: Buffer, server: RedisServerState): Metric {
  const name = asciiLowerCase(token.toString('latin1'))
  if (name === 'key-count') {
    return name
  }
  if (server.slotStats.enabled && Object.hasOwn(USAGE_METRICS, name)) {
    return name as Metric
  }
  throw new RedisCommandError('Unrecognized sort metric for ORDERBY.')
}

function parseOrderOptions(tokens: readonly Buffer[]): {
  limit: number
  ascending: boolean
} {
  let limit = REDIS_CLUSTER_SLOT_COUNT
  let ascending = false
  let limits = 0
  let orders = 0
  for (let i = 0; i < tokens.length; i++) {
    if (equalsAscii(tokens[i], 'limit') && i + 1 < tokens.length) {
      i++
      limit = Number(
        parseInt64InRange(
          tokens[i],
          1n,
          BigInt(REDIS_CLUSTER_SLOT_COUNT),
          () =>
            new RedisCommandError(
              'Limit has to lie in between 1 and 16384 (maximum number of slots).',
            ),
        ),
      )
      limits++
    } else if (equalsAscii(tokens[i], 'asc')) {
      ascending = true
      orders++
    } else if (equalsAscii(tokens[i], 'desc')) {
      ascending = false
      orders++
    } else {
      throw errors.syntax()
    }
    if (limits > 1 || orders > 1) {
      throw new RedisCommandError(
        'Multiple filters of the same type are disallowed.',
      )
    }
  }
  return { limit, ascending }
}

/** The slots of this node's shard, its master's on a replica, ascending. */
function shardSlots(server: RedisServerState): number[] {
  const node = server.clusterNode
  const master =
    node?.role === 'replica' && node.masterId !== undefined
      ? server.clusterTopology.getNode(node.masterId)
      : node
  const slots: number[] = []
  for (const [min, max] of master?.slots ?? []) {
    for (let slot = min; slot <= max; slot++) slots.push(slot)
  }
  return slots.sort((a, b) => a - b)
}

/** How many keys each slot has, over every database (`countKeysInSlot`). */
function countKeys(server: RedisServerState): ReadonlyMap<number, number> {
  const counts = new Map<number, number>()
  for (const database of server.databases) {
    for (const { key } of database.storedEntries()) {
      const slot = keyHashSlot(key)
      counts.set(slot, (counts.get(slot) ?? 0) + 1)
    }
  }
  return counts
}

function metricOf(
  metric: Metric,
  slot: number,
  server: RedisServerState,
  keyCounts: ReadonlyMap<number, number>,
): number {
  return metric === 'key-count'
    ? (keyCounts.get(slot) ?? 0)
    : server.slotStats.get(slot)[USAGE_METRICS[metric]]
}

function slotStatsReply(
  slots: readonly number[],
  server: RedisServerState,
  keyCounts: ReadonlyMap<number, number>,
): RedisResult {
  const metrics: Metric[] = [
    'key-count',
    ...(server.slotStats.enabled
      ? (Object.keys(USAGE_METRICS) as (keyof typeof USAGE_METRICS)[])
      : []),
  ]
  return RedisResult.create(
    RedisValue.array(
      slots.map(slot =>
        RedisValue.array([
          RedisValue.integer(slot),
          RedisValue.map(
            metrics.map(metric => [
              RedisValue.bulkString(Buffer.from(metric)),
              RedisValue.integer(metricOf(metric, slot, server, keyCounts)),
            ]),
          ),
        ]),
      ),
    ),
  )
}

import { RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import type { RedisClusterTopology, RedisServerState } from '../state'
import { parseClusterSlot } from './cluster-slot'
import {
  dropShardSubscribers,
  redirectAfterThisCommand,
  resetSlotStats,
} from './cluster-slot-owner'
import {
  expectSubcommandArgCount,
  parseInt64Token,
  subcommandArityError,
} from './helpers'

// The CLUSTER subcommands that assign and unassign slots by hand, and those of
// a node's config epoch. As with SETSLOT NODE, every node sees a change at
// once. A real node tells the others of the slots it takes, but not of those it
// drops: they keep the owner they know.

/**
 * CLUSTER ADDSLOTS | DELSLOTS `<slot>` [`<slot>` ...] (redis@7.0.15
 * cluster.c:5360). DELSLOTS takes any node's slots, with keys in them or not.
 */
export function changeSlots(
  subcommand: Buffer,
  rest: readonly Buffer[],
  action: 'add' | 'delete',
  server: RedisServerState,
): RedisResult {
  const { profile, clusterTopology } = server
  expectSubcommandArgCount('CLUSTER', subcommand, rest, { min: 1 }, profile)
  const chosen = new ChosenSlots(clusterTopology, action)
  // 6.2 reads and checks one argument after the other, later versions read
  // all of them first.
  if (profile.has('cluster.slot-ranges')) rest.forEach(parseClusterSlot)
  for (const token of rest) {
    chosen.add(parseClusterSlot(token))
  }
  return applySlots(chosen.ascending(), action, server)
}

/**
 * CLUSTER ADDSLOTSRANGE | DELSLOTSRANGE `<start>` `<end>` [`<start>` `<end>`
 * ...], both ends included (redis@7.0.15 cluster.c:5389).
 */
export function changeSlotRanges(
  subcommand: Buffer,
  rest: readonly Buffer[],
  action: 'add' | 'delete',
  server: RedisServerState,
): RedisResult {
  if (rest.length === 0 || rest.length % 2 === 1) {
    throw subcommandArityError('CLUSTER', subcommand, server.profile)
  }
  const chosen = new ChosenSlots(server.clusterTopology, action)
  for (let i = 0; i < rest.length; i += 2) {
    const start = parseClusterSlot(rest[i])
    const end = parseClusterSlot(rest[i + 1])
    if (start > end) {
      throw new RedisCommandError(
        `start slot number ${start} is greater than end slot number ${end}`,
      )
    }
    for (let slot = start; slot <= end; slot++) chosen.add(slot)
  }
  return applySlots(chosen.ascending(), action, server)
}

/**
 * CLUSTER FLUSHSLOTS (valkey@9.0.0 cluster_legacy.c:7572): the node gives up
 * its own slots, none on a replica.
 */
export function flushSlots(server: RedisServerState): RedisResult {
  if (server.databases.some(database => database.size() > 0)) {
    throw new RedisCommandError(
      'DB must be empty to perform CLUSTER FLUSHSLOTS.',
    )
  }
  const node = server.clusterNode
  if (node?.role === 'master') {
    const slots = node.slots.flatMap(([min, max]) =>
      Array.from({ length: max - min + 1 }, (_, index) => min + index),
    )
    unassignSlots(slots, server)
  }
  return RedisResult.ok()
}

/** CLUSTER BUMPEPOCH: the node takes the greatest config epoch. */
export function bumpEpoch(
  topology: RedisClusterTopology,
  localNodeId: string,
): RedisResult {
  const bumped = topology.claimGreatestEpoch(localNodeId)
  return RedisResult.create(
    RedisValue.simpleString(
      `${bumped ? 'BUMPED' : 'STILL'} ${topology.ownConfigEpoch(localNodeId)}`,
    ),
  )
}

/**
 * CLUSTER SET-CONFIG-EPOCH `<epoch>` (redis@7.0.15 cluster.c:5839). Only a
 * node that is alone and has no epoch yet takes one. No node of the mock is:
 * its masters start with the epochs `redis-cli --cluster create` gives them.
 */
export function setConfigEpoch(
  epochToken: Buffer,
  topology: RedisClusterTopology,
): never {
  const epoch = parseInt64Token(epochToken)
  if (epoch < 0n) {
    throw new RedisCommandError(`Invalid config epoch specified: ${epoch}`)
  }
  throw new RedisCommandError(
    topology.nodes.length > 1
      ? 'The user can assign a config epoch only when the node does not know any other node.'
      : 'Node config epoch is already non-zero',
  )
}

/** The slots a command names, checked one by one (`checkSlotAssignmentsOrReply`). */
class ChosenSlots {
  private readonly slots = new Set<number>()

  constructor(
    private readonly topology: RedisClusterTopology,
    private readonly action: 'add' | 'delete',
  ) {}

  add(slot: number): void {
    const assigned = this.topology.getSlotOwner(slot) !== undefined
    if (this.action === 'add' && assigned) {
      throw new RedisCommandError(`Slot ${slot} is already busy`)
    }
    if (this.action === 'delete' && !assigned) {
      throw new RedisCommandError(`Slot ${slot} is already unassigned`)
    }
    if (this.slots.has(slot)) {
      throw new RedisCommandError(`Slot ${slot} specified multiple times`)
    }
    this.slots.add(slot)
  }

  ascending(): number[] {
    return [...this.slots].sort((a, b) => a - b)
  }
}

/** `clusterUpdateSlots`, once every slot has passed the checks. */
function applySlots(
  slots: readonly number[],
  action: 'add' | 'delete',
  server: RedisServerState,
): RedisResult {
  const { clusterNode: node, clusterTopology: topology } = server
  if (!node) return RedisResult.ok()

  for (const slot of slots) topology.setImporting(node.id, slot, null)
  if (action === 'delete') {
    unassignSlots(slots, server)
    return RedisResult.ok()
  }
  // A real replica takes the slots in its own view alone. No other node ever
  // hears of that, so here they stay unassigned.
  if (node.role !== 'master') return RedisResult.ok()

  server.keepClusterState()
  for (const slot of slots) {
    topology.assignSlot(slot, node.id)
    resetSlotStats(server, slot, true)
  }
  redirectAfterThisCommand(server)
  return RedisResult.ok()
}

function unassignSlots(
  slots: readonly number[],
  server: RedisServerState,
): void {
  const { clusterTopology: topology } = server
  server.keepClusterState()
  const byOwner = new Map<string, number[]>()
  for (const slot of slots) {
    const owner = topology.unassignSlot(slot)
    if (!owner) continue
    resetSlotStats(server, slot, true)
    const lost = byOwner.get(owner.id)
    if (lost) lost.push(slot)
    else byOwner.set(owner.id, [slot])
  }
  for (const [ownerId, lost] of byOwner) {
    dropShardSubscribers(server, lost, ownerId)
  }
  redirectAfterThisCommand(server)
}

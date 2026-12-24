import { equalsAscii } from '../core/ascii-case'
import { parseInt64 } from '../core/int64'
import { errors, RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import { asCString } from '../core/subcommand-errors'
import {
  cloneRedisDataValue,
  keyHashSlot,
  type RedisDatabase,
  type RedisDataValue,
  type RedisServerState,
} from '../state'
import { isEmptyCollection } from '../state/database'
import type { SlotMigrationJob, SlotRange } from '../state/slot-migrations'
import { redirectBlockedClients } from './blocking'
import { parseClusterSlot } from './cluster-slot'
import {
  dropShardSubscribers,
  redirectAfterThisCommand,
  resetSlotStats,
} from './cluster-slot-owner'
import { slotMigrationLogMaxLength } from './config'

type Migration = { ranges: SlotRange[]; targetId: string }

/**
 * CLUSTER MIGRATESLOTS SLOTSRANGE `<start>` `<end>` [...] NODE `<id>`
 * [SLOTSRANGE ...] (`clusterCommandMigrateSlots`, valkey@9.0.0
 * cluster_migrateslots.c:1146). It answers once the jobs are logged. A real
 * node then streams the keys while it goes on serving them; here each job runs
 * whole, right after this command or the EXEC it is in.
 */
export function migrateSlots(
  args: readonly Buffer[],
  localNodeId: string,
  server: RedisServerState,
): RedisResult {
  const refusal = whyNotMigrating(server)
  if (refusal) {
    throw new RedisCommandError(refusal)
  }
  const jobs = parseMigrations(args, localNodeId, server).map(
    ({ ranges, targetId }) =>
      server.slotMigrations.start(ranges, localNodeId, targetId),
  )
  void server.runInTurn(() => {
    // Not awaited: the jobs take turns of their own.
    void runJobs(server, jobs)
  })
  return RedisResult.ok()
}

/** CLUSTER GETSLOTMIGRATIONS (`clusterCommandGetSlotMigrations`, :2382). */
export function getSlotMigrations(server: RedisServerState): RedisResult {
  const jobs = server.slotMigrations.list(slotMigrationLogMaxLength(server))
  return RedisResult.create(
    RedisValue.array(
      jobs.map(job =>
        RedisValue.map([
          textField('name', job.name),
          textField('operation', job.operation),
          textField(
            'slot_ranges',
            job.ranges.map(([start, end]) => `${start}-${end}`).join(' '),
          ),
          ...(job.nodes
            ? [
                textField('target_node', job.nodes.target),
                textField('source_node', job.nodes.source),
              ]
            : []),
          integerField('create_time', job.createdAt),
          integerField('last_update_time', job.updatedAt),
          integerField('last_ack_time', job.createdAt),
          textField('state', job.state),
          textField('message', job.message),
          integerField('cow_size', 0),
        ]),
      ),
    ),
  )
}

/** CLUSTER CANCELSLOTMIGRATIONS: ends every export in progress (:1264). */
export function cancelSlotMigrations(server: RedisServerState): RedisResult {
  if (!server.slotMigrations.finishAll('cancelled')) {
    throw new RedisCommandError('No migrations ongoing')
  }
  return RedisResult.ok()
}

function textField(name: string, value: string): [RedisValue, RedisValue] {
  return [
    RedisValue.bulkString(Buffer.from(name)),
    RedisValue.bulkString(Buffer.from(value)),
  ]
}

function integerField(name: string, value: number): [RedisValue, RedisValue] {
  return [RedisValue.bulkString(Buffer.from(name)), RedisValue.integer(value)]
}

/** `validateSlotMigrationCanStartOrReply` (:503), on either node. */
function whyNotMigrating(server: RedisServerState): string | null {
  const { clusterNode: node, clusterTopology: topology } = server
  if (node?.role !== 'master') {
    return 'Slot migration can only be used on primary nodes.'
  }
  const states = topology.openSlots(node.id).map(({ state }) => state)
  if (states.includes('importing')) {
    return 'Slots are being manually imported'
  }
  if (states.includes('migrating')) {
    return 'Slots are being manually migrated'
  }
  return null
}

function parseMigrations(
  args: readonly Buffer[],
  localNodeId: string,
  server: RedisServerState,
): Migration[] {
  const topology = server.clusterTopology
  const exporting = server.slotMigrations
    .inProgress()
    .flatMap(({ ranges }) => ranges)
  const migrations: Migration[] = []
  let index = 0
  while (index < args.length) {
    if (!equalsAscii(args[index], 'slotsrange')) {
      throw errors.syntax()
    }
    const { ranges, ownerId, next } = parseSlotRanges(args, index + 1, server)
    if (ownerId !== localNodeId) {
      throw new RedisCommandError('Slots are not served by this node.')
    }
    const busy = slotsOf(ranges).find(slot =>
      exporting.some(range => overlap(range, [slot, slot])),
    )
    if (busy !== undefined) {
      throw new RedisCommandError(`I am already migrating slot ${busy}.`)
    }
    if (
      migrations.some(other =>
        other.ranges.some(range => ranges.some(own => overlap(range, own))),
      )
    ) {
      throw new RedisCommandError('Slot ranges in migrations overlap')
    }
    if (next + 1 >= args.length || !equalsAscii(args[next], 'node')) {
      throw errors.syntax()
    }

    const id = asCString(args[next + 1])
    // Ahead of the length check: the ids of this package are shorter.
    const target = topology.getNode(id.toString())
    if (!target) {
      const reason =
        args[next + 1].length === 40 ? 'Unknown node name' : 'Invalid node name'
      throw new RedisCommandError(
        Buffer.concat([Buffer.from(`${reason}: `), id]),
      )
    }
    if (target.id === localNodeId) {
      throw new RedisCommandError('Target node can not be this node.')
    }
    migrations.push({ ranges, targetId: target.id })
    index = next + 2
  }
  return migrations
}

/**
 * `parseSlotRangesOrReply` (:261): the ranges up to the first token that is no
 * integer, at `next`, and the one node that owns their slots.
 */
function parseSlotRanges(
  args: readonly Buffer[],
  from: number,
  server: RedisServerState,
): { ranges: SlotRange[]; ownerId?: string; next: number } {
  const ranges: SlotRange[] = []
  let ownerId: string | undefined
  let next = from
  for (; next < args.length; next += 2) {
    if (parseInt64(args[next].toString()) === undefined) {
      break
    }
    const start = parseClusterSlot(args[next])
    if (next + 1 >= args.length) {
      throw new RedisCommandError('No end slot for final slot range')
    }
    const end = parseClusterSlot(args[next + 1])
    if (start > end) {
      throw new RedisCommandError(
        `Start slot number ${start} is greater than end slot number ${end}.`,
      )
    }
    for (const slot of slotsOf([[start, end]])) {
      const owner = server.clusterTopology.getSlotOwner(slot)
      if (!owner) {
        throw new RedisCommandError(`Slot ${slot} has no node served.`)
      }
      ownerId ??= owner.id
      if (owner.id !== ownerId) {
        throw new RedisCommandError('Requested slots span multiple shards')
      }
    }
    const previous = ranges.find(range => overlap(range, [start, end]))
    if (previous) {
      throw new RedisCommandError(
        `Slot range ${start}-${end} overlaps with previous range ${previous[0]}-${previous[1]}.`,
      )
    }
    ranges.push([start, end])
  }
  if (ranges.length === 0) {
    throw new RedisCommandError('No slot ranges specified')
  }
  return { ranges, ownerId, next }
}

function overlap(a: SlotRange, b: SlotRange): boolean {
  return a[0] <= b[1] && b[0] <= a[1]
}

function slotsOf(ranges: readonly SlotRange[]): number[] {
  return ranges.flatMap(([start, end]) =>
    Array.from({ length: end - start + 1 }, (_, index) => start + index),
  )
}

async function runJobs(
  source: RedisServerState,
  jobs: readonly SlotMigrationJob[],
): Promise<void> {
  const { nodes } = source.clusterTopology
  const order = (server: RedisServerState) =>
    nodes.findIndex(node => node.id === server.clusterNode?.id)
  for (const job of jobs) {
    const target = source.clusterNodeState(job.nodes?.target ?? '')
    if (!target) continue
    // Always in the same order, so two nodes trading slots cannot lock up.
    const [first, second] =
      order(source) < order(target) ? [source, target] : [target, source]
    await first.runInTurn(() =>
      second.runInTurn(() => runJob(source, target, job)),
    )
  }
}

/** Moves the job's slots, unless it ended or cannot run any more. */
function runJob(
  source: RedisServerState,
  target: RedisServerState,
  job: SlotMigrationJob,
): void {
  const topology = source.clusterTopology
  const { slotMigrations } = source
  const slots = slotsOf(job.ranges)
  if (job.state !== 'connecting' || !job.nodes) {
    return
  }
  const { nodes } = job
  if (slots.some(slot => !topology.nodeOwnsSlot(nodes.source, slot))) {
    slotMigrations.finish(job, 'failed', 'Slots are no longer owned by myself')
    return
  }
  const refusal = whyNotMigrating(target)
  if (refusal) {
    slotMigrations.finish(
      job,
      'failed',
      `Received error during handshake to target: -ERR ${refusal}\r\n`,
    )
    return
  }

  const keys = source.databases.map(database => keysBySlot(database))
  for (const [index, database] of source.databases.entries()) {
    for (const key of slots.flatMap(slot => keys[index].get(slot) ?? [])) {
      importKey(database, target.databases[index], key)
    }
  }

  topology.claimGreatestEpoch(nodes.target)
  for (const slot of slots) {
    topology.assignSlot(slot, nodes.target)
    resetSlotStats(source, slot, true)
    dropShardSubscribers(source, slot, nodes.source)
  }
  // Ahead of the keys, whose deletion would answer an XREADGROUP.
  redirectBlockedClients(source)
  for (const slot of slots) {
    for (const [index, database] of source.databases.entries()) {
      for (const key of keys[index].get(slot) ?? []) database.handOver(key)
    }
  }
  redirectAfterThisCommand(source)

  slotMigrations.finish(job, 'success')
  target.slotMigrations.logImport(job, false)
  for (const { id, masterId } of topology.nodes) {
    if (masterId === nodes.target) {
      target.clusterNodeState(id)?.slotMigrations.logImport(job, true)
    }
  }
}

function keysBySlot(database: RedisDatabase): Map<number, Buffer[]> {
  const bySlot = new Map<number, Buffer[]>()
  for (const key of database.keys()) {
    const slot = keyHashSlot(key)
    const keys = bySlot.get(slot)
    if (keys) keys.push(key)
    else bySlot.set(slot, [key])
  }
  return bySlot
}

function importKey(from: RedisDatabase, to: RedisDatabase, key: Buffer): void {
  const entry = from.storedEntry(key)
  if (!entry || isEmptyCollection(entry.value)) {
    return
  }
  const value = cloneRedisDataValue(entry.value)
  if (value.type === 'stream') {
    renewConsumers(value, to.clock.now())
  }
  to.takeOver({ key, value, expiresAt: entry.expiresAt }, importEvents(value))
}

/**
 * The consumers as the target's XCLAIM (one with pending entries) or XGROUP
 * CREATECONSUMER makes them. Its replicas get those too.
 */
function renewConsumers(
  stream: Extract<RedisDataValue, { type: 'stream' }>,
  now: number,
): void {
  for (const group of stream.groups.values()) {
    delete group.replicaEntriesRead
    const claiming = new Set(
      [...group.pending.values()].map(({ consumerId }) => consumerId),
    )
    for (const [id, consumer] of group.consumers) {
      delete consumer.unpropagated
      consumer.seenAt = now
      consumer.activeAt = claiming.has(id) ? now : null
    }
  }
}

/** `AOF_REWRITE_ITEMS_PER_CMD` */
const ITEMS_PER_COMMAND = 64

/**
 * The events of the commands a value is sent as, those of an AOF rewrite
 * (`rewriteObjectRio`, valkey@9.0.0 aof.c:1791-2184).
 */
function importEvents(value: RedisDataValue): string[] {
  const perCommand = (event: string, items: number) =>
    Array<string>(Math.ceil(items / ITEMS_PER_COMMAND)).fill(event)
  switch (value.type) {
    case 'string':
      return ['set']
    case 'list':
      return perCommand('rpush', value.values.length)
    case 'set':
      return perCommand('sadd', value.members.size)
    case 'zset':
      return perCommand('zadd', value.members.size)
    case 'hash': {
      // One HSETEX per field with a TTL, then the others.
      const expiring = [...value.fields.values()].filter(
        ({ expiresAt }) => expiresAt !== undefined,
      )
      return [
        ...expiring.flatMap(() => ['hset', 'hexpire']),
        ...perCommand('hset', value.fields.size - expiring.length),
      ]
    }
    case 'stream':
      return [
        ...(value.entries.length > 0
          ? value.entries.map(() => 'xadd')
          : ['xadd', 'xtrim']),
        'xsetid',
        ...[...value.groups.values()].flatMap(({ consumers }) => [
          'xgroup-create',
          ...[...consumers].map(() => 'xgroup-createconsumer'),
        ]),
      ]
    case 'vectorset':
      // No Valkey has them.
      return ['vadd']
  }
}

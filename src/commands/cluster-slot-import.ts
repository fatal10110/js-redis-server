import type { RedisDatabase, RedisDataValue, RedisServerState } from '../state'
import {
  cloneRedisDataValue,
  createHashData,
  createListData,
  createSetData,
  createSortedSetData,
  createStringData,
} from '../state/data-types'
import { isEmptyCollection } from '../state/database'
import { prepareHashForAdd, writeHashField } from '../state/hash-encoding'
import { prepareListForAdd, recordListPush } from '../state/list-encoding'
import { addSetMember, prepareSetForAdd } from '../state/set-encoding'
import { prepareZsetForAdd, writeZsetScore } from '../state/zset-encoding'
import type { EncodingRules } from '../state/replica-replay'
import { encodingRules } from './encoding-rules'

// How the target of CLUSTER MIGRATESLOTS gets a key: as the commands an AOF
// rewrite writes for it (`rewriteObjectRio`, valkey@9.0.0 aof.c:1791-2281).

/** `AOF_REWRITE_ITEMS_PER_CMD` */
const ITEMS_PER_COMMAND = 64

/** Stores `key` of `from` in database `index` of `target`. */
export function importKey(
  from: RedisDatabase,
  target: RedisServerState,
  index: number,
  key: Buffer,
): void {
  const entry = from.storedEntry(key)
  if (!entry || isEmptyCollection(entry.value)) {
    return
  }
  const source = cloneRedisDataValue(entry.value)
  const rebuilt = (rules: EncodingRules) =>
    rebuild(source, rules, target.clock.now())
  const value = rebuilt(encodingRules(target))
  target.databases[index].takeOver(
    { key, value, expiresAt: entry.expiresAt },
    importEvents(value),
    { onReplica: replica => rebuilt(replica.encodingRules()) },
  )
}

/**
 * The value those commands make, encoded under `limits` of the server that
 * runs them: the target, or a replica of it.
 */
function rebuild(
  source: RedisDataValue,
  limits: EncodingRules,
  now: number,
): RedisDataValue {
  switch (source.type) {
    case 'string':
      return createStringData(source.value)
    case 'list': {
      const list = createListData()
      const rules = limits.list
      for (const values of perCommand(source.values)) {
        prepareListForAdd(list, values, rules)
        for (const value of values) {
          recordListPush(list, value, 'right', rules)
          list.values.push(value)
        }
      }
      return list
    }
    case 'set': {
      const set = createSetData()
      const rules = limits.set
      for (const members of perCommand([...source.members.values()])) {
        prepareSetForAdd(set, members[0], members.length, rules)
        for (const member of members) addSetMember(set, member, rules)
      }
      return set
    }
    case 'zset': {
      const zset = createSortedSetData()
      const rules = limits.zset
      for (const pairs of perCommand([...source.members.values()])) {
        prepareZsetForAdd(
          zset,
          pairs.map(({ member }) => member),
          rules,
        )
        for (const { member, score } of pairs) {
          writeZsetScore(zset, member, score, rules)
        }
      }
      return zset
    }
    case 'hash': {
      const hash = createHashData()
      const rules = limits.hash
      const fields = [...source.fields.values()]
      // One HSETEX per field with a TTL, then the others.
      for (const field of fields) {
        if (field.expiresAt === undefined) continue
        writeHashField(hash, field, rules)
        if (rules.fieldTtlHashtable) hash.encoding = 'hashtable'
      }
      for (const pairs of perCommand(
        fields.filter(({ expiresAt }) => expiresAt === undefined),
      )) {
        prepareHashForAdd(hash, pairs, rules)
        for (const field of pairs) writeHashField(hash, field, rules)
      }
      return hash
    }
    case 'stream':
      // XADDs leave no room of deleted entries in the nodes.
      delete source.nodes
      renewConsumers(source, now)
      return source
    case 'vectorset':
      // No Valkey has them.
      return source
  }
}

function perCommand<T>(items: readonly T[]): T[][] {
  return Array.from(
    { length: Math.ceil(items.length / ITEMS_PER_COMMAND) },
    (_, index) =>
      items.slice(index * ITEMS_PER_COMMAND, (index + 1) * ITEMS_PER_COMMAND),
  )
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

/** The events of the commands `value` is sent as. */
function importEvents(value: RedisDataValue): string[] {
  const eventPerCommand = (event: string, items: number) =>
    Array<string>(Math.ceil(items / ITEMS_PER_COMMAND)).fill(event)
  switch (value.type) {
    case 'string':
      return ['set']
    case 'list':
      return eventPerCommand('rpush', value.values.length)
    case 'set':
      return eventPerCommand('sadd', value.members.size)
    case 'zset':
      return eventPerCommand('zadd', value.members.size)
    case 'hash': {
      const expiring = [...value.fields.values()].filter(
        ({ expiresAt }) => expiresAt !== undefined,
      )
      return [
        ...expiring.flatMap(() => ['hset', 'hexpire']),
        ...eventPerCommand('hset', value.fields.size - expiring.length),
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
      return ['vadd']
  }
}

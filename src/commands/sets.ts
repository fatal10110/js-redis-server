import { asciiUpperCase } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { numkeysGetKeys } from '../core/key-specs'
import { t } from '../core/command-schema'
import { INT64_MAX, clampInt64 } from '../core/int64'
import {
  integer,
  bulk,
  array,
  clampRandomCount,
  parseInt64InRange,
  parseRandomCount,
  randomElement,
  randomPositions,
  randomSample,
  setReply,
} from './helpers'
import { RedisResult } from '../core/redis-result'
import { deferredLength } from '../core/deferred-length'
import { RedisValue } from '../core/redis-value'
import {
  WrongNumberOfArgumentsError,
  WrongTypeRedisError,
  errors,
} from '../core/redis-error'
import {
  createSetData,
  type RedisDatabase,
  type RedisServerState,
  type RedisSetData,
  type StoredView,
} from '../state'
import {
  addSetMember,
  convertToIntsetIfPossible,
  type SetEncodingRules,
} from '../state/set-encoding'
import { replicaValueOf, type ReplicaContext } from '../state/replica-replay'
import { configuredEncodingLimits } from './config'

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/** The server settings that decide a set's encoding (#504, #657). */
export function setEncodingRules(server: RedisServerState): SetEncodingRules {
  const limits = configuredEncodingLimits(server)
  return {
    maxIntsetEntries: limits.setMaxIntsetEntries,
    listpack: server.profile.has('set.listpack-encoding'),
    maxListpackEntries: limits.setMaxListpackEntries,
    maxListpackValue: limits.setMaxListpackValue,
  }
}

type SetReader = (key: Buffer) => StoredView<RedisSetData> | null

/** Reads the replica's own sets, for a STORE command it runs again. */
function replicaSets(replica: ReplicaContext, db: RedisDatabase): SetReader {
  return key => {
    const value = replicaValueOf(replica, db.id, key)
    return value?.type === 'set' ? value : null
  }
}

/**
 * `sinterGenericCommand()`'s walk: the sets sorted smallest first (a stable
 * sort, so equal sizes keep argument order), and the members of the smallest
 * that every other set holds, in its storage order. A missing key is an empty
 * set, so there is no result: `null`. SINTERCARD's `limit` ends the walk early;
 * every key's type is checked before it.
 */
function intersectInOrder(
  readSet: SetReader,
  keys: Buffer[],
  limit = Infinity,
): Buffer[] | null {
  const sets = keys.map(readSet)
  const present: StoredView<RedisSetData>[] = []
  for (const set of sets) {
    if (!set) return null
    present.push(set)
  }
  present.sort((a, b) => a.members.size - b.members.size)
  const [smallest, ...rest] = present
  const result: Buffer[] = []
  for (const [hex, member] of smallest.members) {
    if (!rest.every(set => set.members.has(hex))) continue
    result.push(member)
    if (result.length >= limit) break
  }
  return result
}

/**
 * `sunionDiffGenericCommand()`: the result is built in a fresh set, member by
 * member, so it goes through the same conversions SADD does. It starts as an
 * empty intset, so integers stay sorted until the first non-integer arrives
 * — except that on Redis 8.0 / Valkey 8.0+ (`set.union-diff-hashtable`) a
 * reply-only result (no STORE destination) starts as a hashtable when any
 * source is not an intset, and so keeps the order it walks the sources in.
 * That is Valkey 8.1+'s order for a small result; a Redis 8.0 / Valkey 8.0
 * hashtable's order is undefined.
 */
function unionOrDiff(
  ctx: { db: RedisDatabase; server: RedisServerState },
  keys: Buffer[],
  op: 'union' | 'diff',
  store: boolean,
): RedisSetData {
  const sets = keys.map(key => ctx.db.readSet(key)) // WRONGTYPE for every key first
  const hashtable =
    !store &&
    ctx.server.profile.has('set.union-diff-hashtable') &&
    sets.some(set => !!set && !set.intset)
  const result = createSetData({ intset: !hashtable })
  return fillUnionOrDiff(result, sets, keys, op, setEncodingRules(ctx.server))
}

function fillUnionOrDiff(
  result: RedisSetData,
  sets: readonly (StoredView<RedisSetData> | null)[],
  keys: readonly Buffer[],
  op: 'union' | 'diff',
  rules: SetEncodingRules,
): RedisSetData {
  if (op === 'union') {
    for (const set of sets) {
      if (!set) continue
      for (const member of set.members.values()) {
        addSetMember(result, member, rules)
      }
    }
    return result
  }

  const [first, ...others] = sets
  if (!first) return result
  // The first key given again as a later set empties the difference.
  if (keys.slice(1).some(key => key.equals(keys[0]))) return result

  // Pick the algorithm the way Redis does: #1 walks the first set and tests
  // each member against the others; #2 adds the first set whole and removes
  // every other set's members. They can leave the result in different
  // encodings, so the choice is observable in its order.
  let algoOneWork = 0
  let algoTwoWork = 0
  for (const set of sets) {
    if (!set) continue
    algoOneWork += first.members.size
    algoTwoWork += set.members.size
  }
  algoOneWork = Math.floor(algoOneWork / 2)

  if (algoOneWork <= algoTwoWork) {
    for (const [hex, member] of first.members) {
      if (others.some(set => set?.members.has(hex))) continue
      addSetMember(result, member, rules)
    }
    return result
  }

  for (const member of first.members.values()) {
    addSetMember(result, member, rules)
  }
  for (const set of others) {
    if (result.members.size === 0) break
    if (!set) continue
    for (const hex of set.members.keys()) {
      result.members.delete(hex)
    }
  }
  return result
}

/** SUNIONSTORE / SDIFFSTORE. A replica runs it on its own sets. */
function storeUnionOrDiff(
  ctx: { db: RedisDatabase; server: RedisServerState },
  destKey: Buffer,
  keys: Buffer[],
  op: 'union' | 'diff',
): number {
  return storeSetResult(
    ctx.db,
    destKey,
    unionOrDiff(ctx, keys, op, true),
    replica =>
      fillUnionOrDiff(
        createSetData({ intset: true }),
        keys.map(replicaSets(replica, ctx.db)),
        keys,
        op,
        replica.encodingRules().set,
      ),
  )
}

function storeSetResult(
  db: RedisDatabase,
  destKey: Buffer,
  result: RedisSetData,
  onReplica: (replica: ReplicaContext) => RedisSetData,
): number {
  if (result.members.size === 0) {
    db.delete(destKey)
    return 0
  }
  // One write replacing whatever the destination held, like real Redis's
  // setKey(): any type, its TTL cleared, a single `<command>store` event.
  db.set(destKey, result, { onReplica })
  return result.members.size
}

function bulkMembers(members: Iterable<Buffer>) {
  return array(Array.from(members, member => RedisValue.bulkString(member)))
}

// SMEMBERS, SINTER, SUNION, SDIFF and SPOP with a count reply through
// `addReplySetLen` in Redis (t_set.c): a RESP3 set (`~`), an array on RESP2.
function setMembers(members: Iterable<Buffer>) {
  return setReply(Array.from(members, member => RedisValue.bulkString(member)))
}

/** SINTER's reply, which SMEMBERS shares; `null` when a key is missing. */
function intersection(members: Iterable<Buffer> | null | undefined) {
  const reply = setMembers(members ?? [])
  if (members) deferredLength(reply.value)
  return reply
}

function parseSintercardCount(token: Buffer): number {
  return clampInt64(
    parseInt64InRange(token, 1n, INT64_MAX, errors.numKeysGreaterThanZero),
  )
}

function parseSintercardLimit(token: Buffer): number {
  return clampInt64(
    parseInt64InRange(token, 0n, INT64_MAX, errors.limitCantBeNegative),
  )
}

const sintercardSchema = t.custom<{
  keys: Buffer[]
  limit: number
}>({ min: 2 }, (input, _index, ctx) => {
  if (input.length < 2) {
    throw new WrongNumberOfArgumentsError(ctx.commandName)
  }

  const keyCount = parseSintercardCount(input[0])
  if (keyCount > input.length - 1) {
    throw errors.wrongNumberOfKeys()
  }

  const keys = input.slice(1, 1 + keyCount)
  let cursor = 1 + keyCount
  let limit = 0

  // LIMIT may repeat: each value is validated as it is read, the last wins.
  while (cursor < input.length) {
    const option = asciiUpperCase(input[cursor].toString())
    if (option !== 'LIMIT' || cursor + 1 >= input.length) {
      throw errors.syntax()
    }

    limit = parseSintercardLimit(input[cursor + 1])
    cursor += 2
  }

  return { value: { keys, limit }, nextIndex: cursor }
})

// ---------------------------------------------------------------------------
// SADD key member [member ...]
// ---------------------------------------------------------------------------

export const saddCommand = defineCommand({
  name: 'sadd',
  schema: t.object({ key: t.key(), members: t.variadic(t.bulk(), { min: 1 }) }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const rules = setEncodingRules(ctx.server)
    const added = ctx.db.updateSet(args.key, set => {
      set.prepareForAdd(args.members[0], args.members.length, rules)
      let count = 0
      for (const member of args.members) {
        if (set.addMember(member, rules)) count++
      }
      return count
    })
    return integer(added)
  },
})

// ---------------------------------------------------------------------------
// SREM key member [member ...]
// ---------------------------------------------------------------------------

export const sremCommand = defineCommand({
  name: 'srem',
  schema: t.object({ key: t.key(), members: t.variadic(t.bulk(), { min: 1 }) }),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    if (ctx.db.getType(args.key) === null) return integer(0)
    let removed = 0
    ctx.db.updateSet(args.key, set => {
      for (const member of args.members) {
        if (set.deleteMember(member)) removed++
      }
    })
    if (removed > 0 && (ctx.db.readSet(args.key)?.members.size ?? 0) === 0) {
      ctx.db.delete(args.key)
    }
    return integer(removed)
  },
})

// ---------------------------------------------------------------------------
// SCARD key
// ---------------------------------------------------------------------------

export const scardCommand = defineCommand({
  name: 'scard',
  schema: t.object({ key: t.key() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const set = ctx.db.readSet(args.key)
    return integer(set?.members.size ?? 0)
  },
})

// ---------------------------------------------------------------------------
// SMEMBERS key
// ---------------------------------------------------------------------------

export const smembersCommand = defineCommand({
  name: 'smembers',
  schema: t.object({ key: t.key() }),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const set = ctx.db.readSet(args.key)
    return intersection(set && set.members.values())
  },
})

// ---------------------------------------------------------------------------
// SISMEMBER key member
// ---------------------------------------------------------------------------

export const sismemberCommand = defineCommand({
  name: 'sismember',
  schema: t.object({ key: t.key(), member: t.bulk() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const set = ctx.db.readSet(args.key)
    if (!set) return integer(0)
    return integer(set.members.has(args.member.toString('hex')) ? 1 : 0)
  },
})

// ---------------------------------------------------------------------------
// SMISMEMBER key member [member ...]
// ---------------------------------------------------------------------------

export const smismemberCommand = defineCommand({
  name: 'smismember',
  since: { redis: '6.2.0', valkey: '7.2.0' },
  schema: t.object({ key: t.key(), members: t.variadic(t.bulk(), { min: 1 }) }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const set = ctx.db.readSet(args.key)

    return array(
      args.members.map(member =>
        RedisValue.integer(set?.members.has(member.toString('hex')) ? 1 : 0),
      ),
    )
  },
})

// ---------------------------------------------------------------------------
// SPOP key [count]
// ---------------------------------------------------------------------------

/** spopWithCountCommand() rebuilds the set when few members survive. */
const SPOP_MOVE_STRATEGY_MUL = 5
/** The members of one propagated SREM (`spop.srem-batches`). */
const SPOP_PROPAGATE_BATCH = 1024

export const spopCommand = defineCommand({
  name: 'spop',
  schema: t.object({ key: t.key(), count: t.optionalLast(t.positiveCount()) }),
  flags: ['write', 'random', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const type = ctx.db.getType(args.key)
    if (type === null)
      return args.count === undefined ? bulk(null) : setMembers([])
    if (type !== 'set') throw new WrongTypeRedisError()

    if (args.count === undefined) {
      const member = ctx.db.updateSet(args.key, set => {
        const entries = set.memberEntries()
        const [hex, picked] = entries[ctx.server.random.index(entries.length)]
        set.deleteMemberId(hex)
        set.announceOnReplica('srem')
        return picked
      })
      return bulk(member)
    }

    const count = args.count
    if (count === 0) return setMembers([])

    const rules = setEncodingRules(ctx.server)
    const { random } = ctx.server
    const popped = ctx.db.updateSet(args.key, set => {
      const entries = set.memberEntries()

      // The whole set is popped: Redis replies with an SUNION of the key.
      if (count >= entries.length) {
        const union = unionOrDiff(ctx, [args.key], 'union', false)
        for (const [hex] of entries) set.deleteMemberId(hex)
        // Propagated as DEL.
        set.announceOnReplica()
        return Array.from(union.members.values())
      }

      const members: Buffer[] = []
      for (const position of randomPositions(entries.length, count, random)) {
        const [hex, member] = entries[position]
        set.deleteMemberId(hex)
        members.push(member)
      }
      const batches = ctx.server.profile.has('spop.srem-batches')
        ? Math.ceil(count / SPOP_PROPAGATE_BATCH)
        : count
      set.announceOnReplica(...Array<string>(batches).fill('srem'))

      // When few members survive, Redis moves them into a new set. Through
      // 7.0 that set is created from its first member, so all-integer
      // survivors of a non-intset set become an intset; from 7.2 a
      // non-intset set is rebuilt as a listpack, in its old order.
      const remaining = entries.length - count
      if (remaining * SPOP_MOVE_STRATEGY_MUL <= count && !set.intset) {
        if (rules.listpack) set.rebuildAsListpack(rules)
        else set.convertToIntsetIfPossible(rules)
      }
      return members
    })
    return setMembers(popped)
  },
})

// ---------------------------------------------------------------------------
// SRANDMEMBER key [count]
// ---------------------------------------------------------------------------

const srandmemberCount = ({ count }: { count?: Buffer }) =>
  count && clampRandomCount(parseRandomCount(count), false)

export const srandmemberCommand = defineCommand({
  name: 'srandmember',
  schema: t.object({ key: t.key(), count: t.optionalLast(t.bulk()) }),
  flags: ['readonly', 'random'],
  keys: args => [args.key],
  checkBeforeLookup: srandmemberCount,
  execute: (args, ctx) => {
    const count = srandmemberCount(args)
    const set = ctx.db.readSet(args.key)
    const { random } = ctx.server

    if (count === undefined) {
      if (!set) return bulk(null)
      const { members } = set
      return bulk(randomElement(members.values(), members.size, random) ?? null)
    }

    if (!set || set.members.size === 0) return array([])

    const values = Array.from(set.members.values())
    if (count >= 0) return bulkMembers(randomSample(values, count, random))

    // With repetition, |count| members in random order.
    return RedisResult.create(
      RedisValue.randomPicks(
        values.map(member => RedisValue.bulkString(member)),
        -count,
        random,
      ),
    )
  },
})

// ---------------------------------------------------------------------------
// SDIFF key [key ...]
// ---------------------------------------------------------------------------

export const sdiffCommand = defineCommand({
  name: 'sdiff',
  schema: t.object({ keys: t.variadic(t.key(), { min: 1 }) }),
  flags: ['readonly'],
  keys: args => args.keys,
  execute: (args, ctx) => {
    const diff = unionOrDiff(ctx, args.keys, 'diff', false)
    return setMembers(diff.members.values())
  },
})

// ---------------------------------------------------------------------------
// SINTER key [key ...]
// ---------------------------------------------------------------------------

export const sinterCommand = defineCommand({
  name: 'sinter',
  schema: t.object({ keys: t.variadic(t.key(), { min: 1 }) }),
  flags: ['readonly'],
  keys: args => args.keys,
  execute: (args, ctx) =>
    intersection(intersectInOrder(key => ctx.db.readSet(key), args.keys)),
})

// ---------------------------------------------------------------------------
// SINTERCARD numkeys key [key ...] [LIMIT limit]
// ---------------------------------------------------------------------------

export const sintercardCommand = defineCommand({
  name: 'sintercard',
  rawKeys: numkeysGetKeys(0, 1, 2),
  since: { redis: '7.0.0', valkey: '7.2.0' },
  schema: sintercardSchema,
  flags: ['readonly'],
  keys: args => args.keys,
  execute: (args, ctx) => {
    // LIMIT 0 is no limit.
    const limit = args.limit || undefined
    return integer(
      intersectInOrder(key => ctx.db.readSet(key), args.keys, limit)?.length ??
        0,
    )
  },
})

// ---------------------------------------------------------------------------
// SUNION key [key ...]
// ---------------------------------------------------------------------------

export const sunionCommand = defineCommand({
  name: 'sunion',
  schema: t.object({ keys: t.variadic(t.key(), { min: 1 }) }),
  flags: ['readonly'],
  keys: args => args.keys,
  execute: (args, ctx) => {
    const union = unionOrDiff(ctx, args.keys, 'union', false)
    return setMembers(union.members.values())
  },
})

// ---------------------------------------------------------------------------
// SMOVE source destination member
// ---------------------------------------------------------------------------

export const smoveCommand = defineCommand({
  name: 'smove',
  schema: t.object({ source: t.key(), destination: t.key(), member: t.bulk() }),
  flags: ['write', 'fast'],
  keys: args => [args.source, args.destination],
  execute: (args, ctx) => {
    const sourceType = ctx.db.getType(args.source)
    if (sourceType === null) return integer(0)
    if (sourceType !== 'set') throw new WrongTypeRedisError()

    // validate destination type before mutating source
    const destType = ctx.db.getType(args.destination)
    if (destType !== null && destType !== 'set') throw new WrongTypeRedisError()

    // Same key: real Redis only reports membership, touching nothing.
    if (args.source.equals(args.destination)) {
      return integer(
        ctx.db.readSet(args.source)?.members.has(args.member.toString('hex'))
          ? 1
          : 0,
      )
    }

    // Published as the underlying srem / sadd, as real Redis does (#446). The
    // source is signalled as modified after its events and the `new` of the
    // destination (redis@7.2.4 t_set.c:687-701).
    const moved = ctx.db
      .withOrigin('srem')
      .signalling('none')
      .updateSet(args.source, set => set.deleteMember(args.member))
    if (!moved) return integer(0)

    const target = ctx.db.withOrigin('sadd')
    if (destType === null) target.announceNew(args.destination)
    ctx.db.signalTracking(args.source)

    const rules = setEncodingRules(ctx.server)
    target.announcedNew().updateSet(args.destination, set => {
      // A new destination is created for its one member, as SADD would.
      if (set.size === 0) set.prepareForAdd(args.member, 1, rules)
      set.addMember(args.member, rules)
    })

    return integer(1)
  },
})

// ---------------------------------------------------------------------------
// SDIFFSTORE destination key [key ...]
// ---------------------------------------------------------------------------

export const sdiffstoreCommand = defineCommand({
  name: 'sdiffstore',
  schema: t.object({
    destination: t.key(),
    keys: t.variadic(t.key(), { min: 1 }),
  }),
  flags: ['write', 'denyoom'],
  keys: args => [args.destination, ...args.keys],
  execute: (args, ctx) => {
    return integer(storeUnionOrDiff(ctx, args.destination, args.keys, 'diff'))
  },
})

// ---------------------------------------------------------------------------
// SINTERSTORE destination key [key ...]
// ---------------------------------------------------------------------------

export const sinterstoreCommand = defineCommand({
  name: 'sinterstore',
  schema: t.object({
    destination: t.key(),
    keys: t.variadic(t.key(), { min: 1 }),
  }),
  flags: ['write', 'denyoom'],
  keys: args => [args.destination, ...args.keys],
  execute: (args, ctx) => {
    // The members arrive in the smallest set's order. A result made only of
    // integers is then stored as an intset, sorted (`maybeConvertToIntset`).
    const { db } = ctx
    const intersect = (readSet: SetReader, rules: SetEncodingRules) => {
      const inter = createSetData()
      for (const member of intersectInOrder(readSet, args.keys) ?? []) {
        addSetMember(inter, member, rules)
      }
      convertToIntsetIfPossible(inter, rules)
      return inter
    }
    return integer(
      storeSetResult(
        db,
        args.destination,
        intersect(key => db.readSet(key), setEncodingRules(ctx.server)),
        replica =>
          intersect(replicaSets(replica, db), replica.encodingRules().set),
      ),
    )
  },
})

// ---------------------------------------------------------------------------
// SUNIONSTORE destination key [key ...]
// ---------------------------------------------------------------------------

export const sunionstoreCommand = defineCommand({
  name: 'sunionstore',
  schema: t.object({
    destination: t.key(),
    keys: t.variadic(t.key(), { min: 1 }),
  }),
  flags: ['write', 'denyoom'],
  keys: args => [args.destination, ...args.keys],
  execute: (args, ctx) => {
    return integer(storeUnionOrDiff(ctx, args.destination, args.keys, 'union'))
  },
})

// ---------------------------------------------------------------------------
// Export
// ---------------------------------------------------------------------------

export const setsCommands = [
  saddCommand,
  sremCommand,
  scardCommand,
  smembersCommand,
  sismemberCommand,
  smismemberCommand,
  spopCommand,
  srandmemberCommand,
  sdiffCommand,
  sinterCommand,
  sintercardCommand,
  sunionCommand,
  smoveCommand,
  sdiffstoreCommand,
  sinterstoreCommand,
  sunionstoreCommand,
]

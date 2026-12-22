import { asciiUpperCase, asciiUpperToken } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { t, type ParseContext } from '../core/command-schema'
import { formatIncrByFloatResult } from '../core/double-format'
import {
  addLongDoubles,
  parseLongDouble,
  type LongDouble,
} from '../core/long-double-token'
import { INT64_MAX, INT64_MIN } from '../core/int64'
import type { RedisExecutionContext } from '../core/redis-context'
import {
  RedisCommandError,
  WrongNumberOfArgumentsError,
  errors,
} from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import type { RedisServerState } from '../state'
import type { HashEncodingRules } from '../state/hash-encoding'
import type { TrackedHashData } from '../state/tracked-values'
import { configuredEncodingLimits } from './config'
import {
  array,
  bulk,
  hashFieldTtlSeconds,
  integer,
  ok,
  clampRandomCount,
  parseInt64InRange,
  parseInt64Token,
  parseRandomCount,
  repeatedPicks,
  ttlMilliseconds,
} from './helpers'

type FieldValuePair = { field: Buffer; value: Buffer }
type HrandfieldArgs = {
  key: Buffer
  count: number | undefined
  withValues: boolean
}
type HashFieldsArgs = {
  key: Buffer
  fields: Buffer[]
}
type HashExpireOption = 'NX' | 'XX' | 'GT' | 'LT'
type HashExpireMode =
  'seconds' | 'milliseconds' | 'unix-seconds' | 'unix-milliseconds'

/** The server settings that decide a hash's encoding (#657). */
export function hashEncodingRules(server: RedisServerState): HashEncodingRules {
  const limits = configuredEncodingLimits(server)
  return {
    maxEntries: limits.hashMaxListpackEntries,
    maxValue: limits.hashMaxListpackValue,
    sizeHint: server.profile.has('hash.encoding-size-hint'),
    lengthCheckOnWrite: server.profile.has('hash.write-length-check'),
    fieldTtlHashtable: server.profile.has('hash.field-ttl-hashtable'),
  }
}

const HASH_FIELD_EXPIRATION_SINCE = { redis: '7.4.0', valkey: '9.0.0' } as const
const HGETEX_SINCE = { redis: '8.0.0', valkey: '9.0.0' } as const
const HGETDEL_SINCE = { redis: '8.0.0', valkey: '9.1.0' } as const
const HSETEX_SINCE = { redis: '8.0.0', valkey: '9.0.0' } as const
type HashExpireArgs = {
  key: Buffer
  rawArgs: Buffer[]
}
type ParsedHashExpireArgs = {
  time: bigint
  option: HashExpireOption | undefined
  fields: Buffer[]
}
type HgetexExpiration =
  | { kind: 'keep' }
  | { kind: 'persist' }
  | { kind: 'set'; mode: HashExpireMode; time: bigint }
type HgetexPlan =
  { kind: 'keep' } | { kind: 'persist' } | { kind: 'expireAt'; at: number }
type HgetexArgs = {
  key: Buffer
  expiration: HgetexExpiration
  fields: Buffer[]
}
type HsetexCondition = 'FNX' | 'FXX'
type HsetexExpiration =
  | { kind: 'clear' }
  | { kind: 'keepttl' }
  | { kind: 'set'; mode: HashExpireMode; time: bigint }
type HsetexPlan =
  { kind: 'clear' } | { kind: 'keepttl' } | { kind: 'expireAt'; at: number }
type HsetexArgs = {
  key: Buffer
  condition: HsetexCondition | undefined
  expiration: HsetexExpiration
  pairs: FieldValuePair[]
}

const HASH_FIELD_EXPIRE_MAX_ABS_MS = 0x0000ffffffffffffn >> 2n

function createFieldValuePairsSchema() {
  return t.custom<FieldValuePair[]>(
    { min: 2 },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const pairs: FieldValuePair[] = []
      let cursor = index
      if (cursor >= input.length) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      while (cursor < input.length) {
        const field = input[cursor]
        const value = input[cursor + 1]
        if (!field || !value) {
          throw new WrongNumberOfArgumentsError(ctx.commandName)
        }
        pairs.push({ field, value })
        cursor += 2
      }
      if (pairs.length === 0) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      return { value: pairs, nextIndex: cursor }
    },
  )
}

function createHrandfieldSchema() {
  return t.custom<HrandfieldArgs>(
    { min: 1, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const key = input[index]
      if (!key) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      let cursor = index + 1
      if (cursor >= input.length) {
        return {
          value: { key, count: undefined, withValues: false },
          nextIndex: cursor,
        }
      }

      const count = parseRandomCount(input[cursor])
      cursor++

      let withValues = false
      if (cursor < input.length) {
        if (asciiUpperCase(input[cursor].toString()) !== 'WITHVALUES') {
          throw errors.syntax()
        }

        withValues = true
        cursor++
      }

      if (cursor !== input.length) {
        throw errors.syntax()
      }

      return {
        value: { key, count: clampRandomCount(count, withValues), withValues },
        nextIndex: cursor,
      }
    },
  )
}

function createHashFieldsSchema() {
  return t.custom<HashFieldsArgs>(
    { min: 4, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const key = input[index]
      if (!key || input.length - index < 4) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      const fieldsToken = input[index + 1]
      if (asciiUpperCase(fieldsToken.toString()) !== 'FIELDS') {
        throw errors.fieldsArgumentMissing()
      }

      const fieldCount = parsePositiveFieldCount(input[index + 2])
      const fields = input.slice(index + 3)
      if (fieldCount !== BigInt(fields.length)) {
        throw errors.numFieldsMismatch()
      }

      return {
        value: { key, fields },
        nextIndex: input.length,
      }
    },
  )
}

function createHgetexSchema() {
  return t.custom<HgetexArgs>(
    { min: 4, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const key = input[index]
      if (!key || input.length - index < 4) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      const { expiration, nextIndex } = parseHgetexExpiration(
        input,
        index + 1,
        ctx.commandName,
      )

      const fieldsToken = input[nextIndex]
      if (!fieldsToken || asciiUpperCase(fieldsToken.toString()) !== 'FIELDS') {
        throw errors.fieldsArgumentMissing()
      }

      const fieldCountToken = input[nextIndex + 1]
      if (!fieldCountToken) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      const fieldCount = parsePositiveFieldCount(fieldCountToken)
      const fields = input.slice(nextIndex + 2)
      if (fieldCount !== BigInt(fields.length)) {
        throw errors.numFieldsMismatch()
      }

      return { value: { key, expiration, fields }, nextIndex: input.length }
    },
  )
}

function parseHgetexExpiration(
  input: readonly Buffer[],
  index: number,
  commandName: string,
): { expiration: HgetexExpiration; nextIndex: number } {
  const token = asciiUpperToken(input[index])
  if (token === 'PERSIST') {
    return { expiration: { kind: 'persist' }, nextIndex: index + 1 }
  }

  const mode = hgetexExpireMode(token)
  if (!mode) {
    return { expiration: { kind: 'keep' }, nextIndex: index }
  }

  const timeToken = input[index + 1]
  if (!timeToken) {
    throw new WrongNumberOfArgumentsError(commandName)
  }

  const time = parseInt64Token(timeToken)
  return { expiration: { kind: 'set', mode, time }, nextIndex: index + 2 }
}

function hgetexExpireMode(
  token: string | undefined,
): HashExpireMode | undefined {
  if (token === 'EX') return 'seconds'
  if (token === 'PX') return 'milliseconds'
  if (token === 'EXAT') return 'unix-seconds'
  if (token === 'PXAT') return 'unix-milliseconds'
  return undefined
}

function createHsetexSchema() {
  return t.custom<HsetexArgs>(
    { min: 5, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const key = input[index]
      if (!key || input.length - index < 5) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      let cursor = index + 1
      let condition: HsetexCondition | undefined
      let expiration: HsetexExpiration = { kind: 'clear' }
      let expirationSet = false

      // FNX/FXX and the expiration clause may appear in either order, same
      // as real Redis — keep consuming recognized tokens until FIELDS.
      while (cursor < input.length) {
        const token = asciiUpperCase(input[cursor].toString())

        if (token === 'FNX' || token === 'FXX') {
          if (condition) {
            throw new RedisCommandError(
              'Only one of FXX or FNX arguments can be specified',
            )
          }
          condition = token
          cursor += 1
          continue
        }

        if (token === 'KEEPTTL') {
          if (expirationSet) {
            throw errors.hashFieldExpireOptionConflict()
          }
          expiration = { kind: 'keepttl' }
          expirationSet = true
          cursor += 1
          continue
        }

        const mode = hgetexExpireMode(token)
        if (mode) {
          if (expirationSet) {
            throw errors.hashFieldExpireOptionConflict()
          }
          const timeToken = input[cursor + 1]
          if (!timeToken) {
            throw new WrongNumberOfArgumentsError(ctx.commandName)
          }
          expiration = {
            kind: 'set',
            mode,
            time: parseInt64Token(timeToken),
          }
          expirationSet = true
          cursor += 2
          continue
        }

        break
      }

      const fieldsToken = input[cursor]
      if (!fieldsToken) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      if (asciiUpperCase(fieldsToken.toString()) !== 'FIELDS') {
        throw new RedisCommandError(`unknown argument: ${fieldsToken}`)
      }
      cursor += 1

      const fieldCountToken = input[cursor]
      if (!fieldCountToken) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      const fieldCount = parseHsetexFieldCount(fieldCountToken)
      cursor += 1

      const rest = input.slice(cursor)
      if (BigInt(rest.length) !== fieldCount * 2n) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      const pairs: FieldValuePair[] = []
      for (let i = 0; i < rest.length; i += 2) {
        pairs.push({ field: rest[i], value: rest[i + 1] })
      }

      return {
        value: { key, condition, expiration, pairs },
        nextIndex: input.length,
      }
    },
  )
}

function parseHsetexFieldCount(token: Buffer): bigint {
  return parseInt64InRange(token, 1n, INT64_MAX, errors.invalidNumberOfFields)
}

function resolveHsetexPlan(expiration: HsetexExpiration): HsetexPlan {
  if (expiration.kind === 'set') {
    return {
      kind: 'expireAt',
      at: hashExpireTimeToTimestamp(expiration.time, expiration.mode, 'hsetex'),
    }
  }
  return expiration
}

function setexHashFields(
  args: HsetexArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  // Resolve the target timestamp up front so an invalid expire time is
  // reported even when the condition would otherwise skip the write,
  // matching the HGETEX ordering.
  const plan = resolveHsetexPlan(args.expiration)
  const now = Date.now()
  const rules = hashEncodingRules(ctx.server)

  // The condition check and the write share one updateHash call: TrackedHashData
  // (unlike the raw getHash() result) already knows how to check field
  // existence with expiry, and skipping any mutating call when the condition
  // fails means the framework never persists a hash for a previously-missing
  // key (see keyspace.ts's dirty/committed tracking).
  const conditionMet = ctx.db.withOrigin('hset').updateHash(args.key, hash => {
    if (args.condition) {
      const met = args.pairs.every(({ field }) => {
        const exists = hash.hasField(field)
        return args.condition === 'FNX' ? !exists : exists
      })
      if (!met) return false
    }

    // Valkey's HSETEX has no up-front conversion (valkey@9.0.0 t_hash.c:1264).
    if (!rules.fieldTtlHashtable) hash.prepareForAdd(args.pairs, rules)
    const options = { forceDirty: true, keepTtl: plan.kind === 'keepttl' }
    for (const { field, value } of args.pairs) {
      hash.setField(field, value, options, rules)
    }
    return true
  })

  if (!conditionMet) {
    return integer(0)
  }

  // Real Redis announces the TTL as its own event after `hset`: `hexpire`,
  // or `hdel` (then `del` if the hash empties) for a time already past.
  if (plan.kind === 'expireAt') {
    const expired = plan.at <= now
    ctx.db
      .withOrigin(expired ? 'hdel' : 'hexpire')
      .updateHash(args.key, hash => {
        for (const { field } of args.pairs) {
          if (expired) hash.deleteField(field)
          else hash.setFieldExpiration(field, plan.at, rules)
        }
      })
  }

  return integer(1)
}

function persistHashFields(
  args: HashFieldsArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  const existingHash = ctx.db.getHash(args.key)
  if (!existingHash) {
    return array(args.fields.map(() => RedisValue.integer(-2)))
  }

  return ctx.db.updateHash(args.key, hash => {
    return array(
      args.fields.map(field => {
        const entry = hash.getField(field)
        if (!entry) {
          return RedisValue.integer(-2)
        }

        if (entry.expiresAt === undefined) {
          return RedisValue.integer(-1)
        }

        hash.clearFieldExpiration(field)
        return RedisValue.integer(1)
      }),
    )
  })
}

function hashFieldTtls(
  args: HashFieldsArgs,
  ctx: RedisExecutionContext,
  mode: 'seconds' | 'milliseconds',
): RedisResult {
  const existingHash = ctx.db.getHash(args.key)
  if (!existingHash) {
    return array(args.fields.map(() => RedisValue.integer(-2)))
  }

  return ctx.db.updateHash(args.key, hash => {
    // One clock snapshot, taken before getField's own expiry check: a field
    // still live at that later check has expiresAt > now, so its TTL can
    // never round down to 0 between the two clock reads.
    const now = Date.now()
    return array(
      args.fields.map(field => {
        const entry = hash.getField(field)
        if (!entry) {
          return RedisValue.integer(-2)
        }

        if (entry.expiresAt === undefined) {
          return RedisValue.integer(-1)
        }

        const ttl =
          mode === 'seconds'
            ? hashFieldTtlSeconds(entry.expiresAt, now)
            : ttlMilliseconds(entry.expiresAt, now)
        return RedisValue.integer(ttl)
      }),
    )
  })
}

function createHashExpireSchema() {
  return t.custom<HashExpireArgs>(
    { min: 5, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const key = input[index]
      if (!key || input.length - index < 5) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      return {
        value: { key, rawArgs: input.slice(index + 1) },
        nextIndex: input.length,
      }
    },
  )
}

function parseHashExpireArgs(
  rawArgs: readonly Buffer[],
  commandName: string,
): ParsedHashExpireArgs {
  const time = parseInt64Token(rawArgs[0])
  let cursor = 1

  let option: HashExpireOption | undefined
  const maybeOption = asciiUpperCase(rawArgs[cursor].toString())
  if (isHashExpireOption(maybeOption)) {
    option = maybeOption
    cursor += 1
  }

  const fieldsToken = rawArgs[cursor]
  if (!fieldsToken) {
    throw new WrongNumberOfArgumentsError(commandName)
  }
  if (asciiUpperCase(fieldsToken.toString()) !== 'FIELDS') {
    throw errors.fieldsArgumentMissing()
  }

  const fieldCountToken = rawArgs[cursor + 1]
  if (!fieldCountToken) {
    throw new WrongNumberOfArgumentsError(commandName)
  }

  const fieldCount = parseHashExpireFieldCount(fieldCountToken)
  const fields = rawArgs.slice(cursor + 2)
  if (fieldCount !== BigInt(fields.length)) {
    throw errors.numFieldsMismatch()
  }

  return { time, option, fields }
}

function parsePositiveFieldCount(token: Buffer): bigint {
  return parseInt64InRange(token, 1n, INT64_MAX, errors.numFieldsNotPositive)
}

function parseHashExpireFieldCount(token: Buffer): bigint {
  return parseInt64InRange(
    token,
    1n,
    INT64_MAX,
    errors.numFieldsParamNotPositive,
  )
}

function isHashExpireOption(value: string): value is HashExpireOption {
  return value === 'NX' || value === 'XX' || value === 'GT' || value === 'LT'
}

function withExistingHash<TResult>(
  ctx: RedisExecutionContext,
  key: Buffer,
  missing: () => TResult,
  callback: (hash: TrackedHashData) => TResult,
): TResult {
  const hash = ctx.db.getHash(key)
  if (!hash) return missing()

  return ctx.db.updateHash(key, callback)
}

function expireHashFields(
  args: HashExpireArgs,
  ctx: RedisExecutionContext,
  mode: HashExpireMode,
): RedisResult {
  const commandName = hashExpireCommandName(mode)
  const existingHash = ctx.db.getHash(args.key)
  const parsedArgs = parseHashExpireArgs(args.rawArgs, commandName)
  const expiresAt = hashExpireTimeToTimestamp(
    parsedArgs.time,
    mode,
    commandName,
  )
  const now = Date.now()

  if (!existingHash) {
    return array(parsedArgs.fields.map(() => RedisValue.integer(-2)))
  }

  // Real Redis publishes every variant (HEXPIRE/HPEXPIRE/HEXPIREAT/
  // HPEXPIREAT) as `hexpire`, and a time already past — which deletes the
  // fields — as `hdel` (then `del` if the hash empties).
  const origin = expiresAt <= now ? 'hdel' : 'hexpire'
  const rules = hashEncodingRules(ctx.server)
  return ctx.db.withOrigin(origin).updateHash(args.key, hash => {
    return array(
      parsedArgs.fields.map(field => {
        const entry = hash.getField(field)
        if (!entry) {
          return RedisValue.integer(-2)
        }

        if (
          !shouldApplyHashExpire(entry.expiresAt, expiresAt, parsedArgs.option)
        ) {
          return RedisValue.integer(0)
        }

        if (expiresAt <= now) {
          hash.deleteField(field)
          return RedisValue.integer(2)
        }

        hash.setFieldExpiration(field, expiresAt, rules)
        return RedisValue.integer(1)
      }),
    )
  })
}

function resolveHgetexPlan(expiration: HgetexExpiration): HgetexPlan {
  if (expiration.kind === 'set') {
    return {
      kind: 'expireAt',
      at: hashExpireTimeToTimestamp(expiration.time, expiration.mode, 'hgetex'),
    }
  }
  return expiration
}

function getexHashFields(
  args: HgetexArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  // Resolve the target timestamp up front so an invalid expire time is
  // reported even when the key is missing, matching the HEXPIRE ordering.
  const plan = resolveHgetexPlan(args.expiration)

  const existingHash = ctx.db.getHash(args.key)
  if (!existingHash) {
    return array(args.fields.map(() => RedisValue.bulkString(null)))
  }

  const now = Date.now()
  const rules = hashEncodingRules(ctx.server)
  const values = ctx.db
    .withOrigin(hgetexEvent(plan, now))
    .updateHash(args.key, hash => {
      const replies: RedisValue[] = []
      for (const field of args.fields) {
        const entry = hash.getField(field)
        replies.push(RedisValue.bulkString(entry?.value ?? null))
        if (!entry) continue

        if (plan.kind === 'persist') {
          hash.clearFieldExpiration(field)
          continue
        }

        if (plan.kind === 'expireAt') {
          if (plan.at <= now) {
            hash.deleteField(field)
          } else {
            hash.setFieldExpiration(field, plan.at, rules)
          }
        }
      }
      return replies
    })

  return array(values)
}

// HGETEX's keyspace event is the operation it performs: `hpersist`, `hexpire`,
// or `hdel` (then `del` if the hash empties) for an expiry already past. A
// plain HGETEX changes nothing, so its name is never published.
function hgetexEvent(plan: HgetexPlan, now: number): string {
  if (plan.kind === 'persist') return 'hpersist'
  if (plan.kind === 'expireAt') return plan.at <= now ? 'hdel' : 'hexpire'
  return 'hgetex'
}

function hashExpireTimeToTimestamp(
  value: bigint,
  mode: HashExpireMode,
  commandName: string,
): number {
  if (value < 0n) {
    throw new RedisCommandError('invalid expire time, must be >= 0')
  }

  const isSecondsMode = mode === 'seconds' || mode === 'unix-seconds'
  if (isSecondsMode && value > HASH_FIELD_EXPIRE_MAX_ABS_MS / 1000n) {
    throw errors.invalidExpireTime(commandName)
  }

  const milliseconds = isSecondsMode ? value * 1000n : value
  const baseTime =
    mode === 'seconds' || mode === 'milliseconds' ? BigInt(Date.now()) : 0n

  if (milliseconds > HASH_FIELD_EXPIRE_MAX_ABS_MS - baseTime) {
    throw errors.invalidExpireTime(commandName)
  }

  return Number(milliseconds + baseTime)
}

function hashExpireCommandName(mode: HashExpireMode): string {
  if (mode === 'seconds') {
    return 'hexpire'
  }

  if (mode === 'milliseconds') {
    return 'hpexpire'
  }

  if (mode === 'unix-seconds') {
    return 'hexpireat'
  }

  return 'hpexpireat'
}

function shouldApplyHashExpire(
  currentExpiresAt: number | undefined,
  nextExpiresAt: number,
  option: HashExpireOption | undefined,
): boolean {
  if (option === 'NX') {
    return currentExpiresAt === undefined
  }

  if (option === 'XX') {
    return currentExpiresAt !== undefined
  }

  if (option === 'GT') {
    return currentExpiresAt !== undefined && nextExpiresAt > currentExpiresAt
  }

  if (option === 'LT') {
    return currentExpiresAt === undefined || nextExpiresAt < currentExpiresAt
  }

  return true
}

function randomHashEntries<TValue>(entries: TValue[], count: number): TValue[] {
  if (count === 0) return []

  if (count > 0) {
    const limit = Math.min(count, entries.length)
    const pool = entries.slice()
    const result: TValue[] = []

    for (let i = 0; i < limit; i++) {
      const j = i + Math.floor(Math.random() * (pool.length - i))
      ;[pool[i], pool[j]] = [pool[j], pool[i]]
      result.push(pool[i])
    }

    return result
  }

  const picks = repeatedPicks(count)
  const result: TValue[] = []
  for (let i = 0; i < picks; i++) {
    result.push(entries[Math.floor(Math.random() * entries.length)])
  }

  return result
}

function hashEntriesResult(
  entries: FieldValuePair[],
  withValues: boolean,
): RedisResult {
  if (!withValues) {
    return array(entries.map(({ field }) => RedisValue.bulkString(field)))
  }

  // WITHVALUES is a flat [field, value, ...] array on RESP2 and an array of
  // [field, value] pairs on RESP3 — same shape as sorted-set WITHSCORES.
  return RedisResult.create(
    RedisValue.flatPairs(
      entries.map(({ field, value }) => [
        RedisValue.bulkString(field),
        RedisValue.bulkString(value),
      ]),
    ),
  )
}

export const hsetCommand = defineCommand({
  name: 'hset',
  schema: t.object({ key: t.key(), pairs: createFieldValuePairsSchema() }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const rules = hashEncodingRules(ctx.server)
    const added = ctx.db.updateHash(args.key, hash => {
      hash.prepareForAdd(args.pairs, rules)
      let count = 0
      for (const { field, value } of args.pairs) {
        const options = { forceDirty: true }
        if (hash.setField(field, value, options, rules).added) count++
      }
      return count
    })
    return integer(added)
  },
})

export const hsetnxCommand = defineCommand({
  name: 'hsetnx',
  schema: t.object({ key: t.key(), field: t.bulk(), value: t.bulk() }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const rules = hashEncodingRules(ctx.server)
    const set = ctx.db.updateHash(args.key, hash => {
      // 6.2 converts for a long argument before it looks for the field
      // (redis@6.2.14 t_hash.c:646), so even when it then writes nothing.
      if (!rules.lengthCheckOnWrite) hash.prepareForAdd([args], rules)
      return hash.setFieldIfAbsent(args.field, args.value, rules)
    })
    return integer(set ? 1 : 0)
  },
})

export const hgetCommand = defineCommand({
  name: 'hget',
  schema: t.object({ key: t.key(), field: t.bulk() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    return withExistingHash(
      ctx,
      args.key,
      () => bulk(null),
      hash => bulk(hash.getField(args.field)?.value ?? null),
    )
  },
})

export const hdelCommand = defineCommand({
  name: 'hdel',
  schema: t.object({ key: t.key(), fields: t.variadic(t.bulk(), { min: 1 }) }),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const existingHash = ctx.db.getHash(args.key)
    if (!existingHash) return integer(0)

    let deleted = 0
    const remaining = ctx.db.updateHash(args.key, hash => {
      for (const field of args.fields) {
        if (hash.deleteField(field)) deleted++
      }
      return hash.size
    })
    if (remaining === 0) {
      ctx.db.delete(args.key)
    }
    return integer(deleted)
  },
})

export const hgetdelCommand = defineCommand({
  name: 'hgetdel',
  since: HGETDEL_SINCE,
  schema: createHashFieldsSchema(),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    if (!ctx.db.getHash(args.key)) {
      return array(args.fields.map(() => RedisValue.bulkString(null)))
    }

    // Real Redis publishes HGETDEL as `hdel` (then `del` if the hash empties).
    const values = ctx.db.withOrigin('hdel').updateHash(args.key, hash => {
      const replies: RedisValue[] = []
      for (const field of args.fields) {
        const entry = hash.getField(field)
        replies.push(RedisValue.bulkString(entry?.value ?? null))
        if (entry) hash.deleteField(field)
      }
      return replies
    })

    return array(values)
  },
})

export const hgetexCommand = defineCommand({
  name: 'hgetex',
  since: HGETEX_SINCE,
  schema: createHgetexSchema(),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: getexHashFields,
})

export const hsetexCommand = defineCommand({
  name: 'hsetex',
  since: HSETEX_SINCE,
  schema: createHsetexSchema(),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: setexHashFields,
})

export const hpersistCommand = defineCommand({
  name: 'hpersist',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashFieldsSchema(),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: persistHashFields,
})

export const hexpireCommand = defineCommand({
  name: 'hexpire',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashExpireSchema(),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => expireHashFields(args, ctx, 'seconds'),
})

export const hpexpireCommand = defineCommand({
  name: 'hpexpire',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashExpireSchema(),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => expireHashFields(args, ctx, 'milliseconds'),
})

export const hexpireatCommand = defineCommand({
  name: 'hexpireat',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashExpireSchema(),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => expireHashFields(args, ctx, 'unix-seconds'),
})

export const hpexpireatCommand = defineCommand({
  name: 'hpexpireat',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashExpireSchema(),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => expireHashFields(args, ctx, 'unix-milliseconds'),
})

export const httlCommand = defineCommand({
  name: 'httl',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashFieldsSchema(),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => hashFieldTtls(args, ctx, 'seconds'),
})

export const hpttlCommand = defineCommand({
  name: 'hpttl',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashFieldsSchema(),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => hashFieldTtls(args, ctx, 'milliseconds'),
})

export const hmsetCommand = defineCommand({
  name: 'hmset',
  schema: t.object({ key: t.key(), pairs: createFieldValuePairsSchema() }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const rules = hashEncodingRules(ctx.server)
    ctx.db.updateHash(args.key, hash => {
      hash.prepareForAdd(args.pairs, rules)
      for (const { field, value } of args.pairs) {
        hash.setField(field, value, { forceDirty: true }, rules)
      }
    })
    return ok()
  },
})

export const hmgetCommand = defineCommand({
  name: 'hmget',
  schema: t.object({ key: t.key(), fields: t.variadic(t.bulk(), { min: 1 }) }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    return withExistingHash(
      ctx,
      args.key,
      () => array(args.fields.map(() => RedisValue.bulkString(null))),
      hash =>
        array(
          args.fields.map(field => {
            const entry = hash.getField(field)
            return RedisValue.bulkString(entry?.value ?? null)
          }),
        ),
    )
  },
})

export const hgetallCommand = defineCommand({
  name: 'hgetall',
  schema: t.object({ key: t.key() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    return withExistingHash(
      ctx,
      args.key,
      () => RedisResult.create(RedisValue.map([])),
      hash => {
        const entries: [RedisValue, RedisValue][] = []
        for (const { field, value } of hash.entries()) {
          entries.push([
            RedisValue.bulkString(field),
            RedisValue.bulkString(value),
          ])
        }
        return RedisResult.create(RedisValue.map(entries))
      },
    )
  },
})

export const hkeysCommand = defineCommand({
  name: 'hkeys',
  schema: t.object({ key: t.key() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    return withExistingHash(
      ctx,
      args.key,
      () => array([]),
      hash =>
        array(
          Array.from(hash.entries()).map(({ field }) =>
            RedisValue.bulkString(field),
          ),
        ),
    )
  },
})

export const hvalsCommand = defineCommand({
  name: 'hvals',
  schema: t.object({ key: t.key() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    return withExistingHash(
      ctx,
      args.key,
      () => array([]),
      hash =>
        array(
          Array.from(hash.entries()).map(({ value }) =>
            RedisValue.bulkString(value),
          ),
        ),
    )
  },
})

export const hrandfieldCommand = defineCommand({
  name: 'hrandfield',
  since: { redis: '6.2.0', valkey: '7.2.0' },
  schema: createHrandfieldSchema(),
  flags: ['readonly', 'random'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    return withExistingHash(
      ctx,
      args.key,
      () => (args.count === undefined ? bulk(null) : array([])),
      hash => {
        const entries = Array.from(hash.entries())
        if (entries.length === 0) {
          return args.count === undefined ? bulk(null) : array([])
        }

        if (args.count === undefined) {
          const entry = entries[Math.floor(Math.random() * entries.length)]
          return bulk(entry.field)
        }

        return hashEntriesResult(
          randomHashEntries(entries, args.count),
          args.withValues,
        )
      },
    )
  },
})

export const hlenCommand = defineCommand({
  name: 'hlen',
  schema: t.object({ key: t.key() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    return withExistingHash(
      ctx,
      args.key,
      () => integer(0),
      hash => integer(hash.size),
    )
  },
})

export const hexistsCommand = defineCommand({
  name: 'hexists',
  schema: t.object({ key: t.key(), field: t.bulk() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    return withExistingHash(
      ctx,
      args.key,
      () => integer(0),
      hash => integer(hash.hasField(args.field) ? 1 : 0),
    )
  },
})

export const hincrbyCommand = defineCommand({
  name: 'hincrby',
  schema: t.object({
    key: t.key(),
    field: t.bulk(),
    increment: t.bigInteger(),
  }),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const rules = hashEncodingRules(ctx.server)
    const result = ctx.db.updateHash(args.key, hash => {
      const entry = hash.getField(args.field)
      let current = 0n
      if (entry) {
        // Redis parses the stored value as a 64-bit signed integer; a value
        // outside that range is "hash value is not an integer", not overflow.
        current = parseInt64Token(entry.value, errors.hashValueNotInteger)
      }
      const next = current + args.increment
      if (next < INT64_MIN || next > INT64_MAX) {
        throw errors.incrDecrOverflow()
      }
      const valueBuf = Buffer.from(next.toString())
      hash.setField(
        args.field,
        valueBuf,
        { forceDirty: true, keepTtl: true },
        rules,
      )
      return next
    })
    return integer(result)
  },
})

export const hincrbyfloatCommand = defineCommand({
  name: 'hincrbyfloat',
  schema: t.object({ key: t.key(), field: t.bulk(), increment: t.bulk() }),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    // Redis' order (t_hash.c): the increment is parsed with string2ld() (see
    // parseLongDouble) and refused if infinite *before* the type check.
    // The stored value is parsed the same way, so a stored "inf" or "0x10" is
    // a valid operand; only the sum is then checked for NaN/Infinity.
    const increment = parseLongDouble(args.increment)
    if (increment === undefined) {
      throw errors.expectedFloat()
    }
    if (increment.infinite) {
      throw new RedisCommandError('value is NaN or Infinity')
    }

    const rules = hashEncodingRules(ctx.server)
    const result = ctx.db.updateHash(args.key, hash => {
      const entry = hash.getField(args.field)
      let current: LongDouble = { negative: false, mantissa: 0n, exponent: 0 }
      if (entry) {
        const parsed = parseLongDouble(entry.value)
        if (parsed === undefined) {
          throw errors.hashValueNotFloat()
        }
        current = parsed
      }
      // The sum is a `long double`, like the operands (#512).
      const next = addLongDoubles(current, increment)
      if (next === undefined) {
        throw errors.incrByFloatNanOrInfinity()
      }
      // ld2string(…, LD_STR_HUMAN): the reply and the stored value (#543).
      const valueBuf = Buffer.from(formatIncrByFloatResult(next))
      hash.setField(
        args.field,
        valueBuf,
        { forceDirty: true, keepTtl: true },
        rules,
      )
      return valueBuf
    })
    return bulk(result)
  },
})

export const hstrlenCommand = defineCommand({
  name: 'hstrlen',
  schema: t.object({ key: t.key(), field: t.bulk() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    return withExistingHash(
      ctx,
      args.key,
      () => integer(0),
      hash => integer(hash.getField(args.field)?.value.byteLength ?? 0),
    )
  },
})

export const hashesCommands = [
  hsetCommand,
  hsetnxCommand,
  hgetCommand,
  hdelCommand,
  hgetdelCommand,
  hgetexCommand,
  hsetexCommand,
  hpersistCommand,
  hexpireCommand,
  hpexpireCommand,
  hexpireatCommand,
  hpexpireatCommand,
  httlCommand,
  hpttlCommand,
  hmsetCommand,
  hmgetCommand,
  hgetallCommand,
  hkeysCommand,
  hvalsCommand,
  hrandfieldCommand,
  hlenCommand,
  hexistsCommand,
  hincrbyCommand,
  hincrbyfloatCommand,
  hstrlenCommand,
]

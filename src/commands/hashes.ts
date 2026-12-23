import { asciiUpperCase, asciiUpperToken } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { t, type ParseContext } from '../core/command-schema'
import { formatIncrByFloatResult } from '../core/double-format'
import {
  addLongDoubles,
  parseLongDouble,
  type LongDouble,
} from '../core/long-double-token'
import { exactInt64, INT64_MAX, INT64_MIN, type Int64 } from '../core/int64'
import type { CompatibilityProfile } from '../core/compatibility'
import type { RedisExecutionContext } from '../core/redis-context'
import {
  RedisCommandError,
  WrongNumberOfArgumentsError,
  errors,
} from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import type { RedisServerState } from '../state'
import type { RedisHashData, StoredView } from '../state/data-types'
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
  randomElement,
  randomSample,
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
/** For a command that orders its argument checks and key lookup itself. */
type HashRawArgs = {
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
  { kind: 'keep' } | { kind: 'persist' } | { kind: 'expireAt'; at: Int64 }
type HgetexArgs = {
  key: Buffer
  expiration: HgetexExpiration
  fields: Buffer[]
}
type HsetexCondition = 'FNX' | 'FXX'
type HsetexExpiration =
  | { kind: 'clear' }
  | { kind: 'keepttl' }
  | { kind: 'set'; mode: HashExpireMode; time: Buffer }
type HsetexPlan =
  { kind: 'clear' } | { kind: 'keepttl' } | { kind: 'expireAt'; at: Int64 }
type HsetexArgs = {
  key: Buffer
  condition: HsetexCondition | undefined
  expiration: HsetexExpiration
  pairs: FieldValuePair[]
}

/** Redis' HFE_MAX_ABS_TIME_MSEC; Valkey's limit is INT64_MAX (#665). */
const REDIS_HASH_FIELD_EXPIRE_MAX_ABS_MS = 0x0000ffffffffffffn >> 2n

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

      return {
        value: { key, fields: parseHashFields(input.slice(index + 1)) },
        nextIndex: input.length,
      }
    },
  )
}

/** `FIELDS numfields field [field ...]`, three arguments at least. */
function parseHashFields(rawArgs: readonly Buffer[]): Buffer[] {
  if (asciiUpperCase(rawArgs[0].toString()) !== 'FIELDS') {
    throw errors.fieldsArgumentMissing()
  }

  const fieldCount = parsePositiveFieldCount(rawArgs[1])
  const fields = rawArgs.slice(2)
  if (fieldCount !== BigInt(fields.length)) {
    throw errors.numFieldsMismatch()
  }
  return fields
}

/**
 * The same for HTTL, HPTTL, HEXPIRETIME and HPEXPIRETIME on Valkey, which does
 * not look at the FIELDS keyword (valkey@9.0.0 t_hash.c:1826).
 */
function parseValkeyTimedFields(rawArgs: readonly Buffer[]): Buffer[] {
  const fieldCount = parseInt64Token(rawArgs[1])
  const fields = rawArgs.slice(2)
  if (fieldCount !== BigInt(fields.length)) {
    throw errors.syntax()
  }
  return fields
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

      if (ctx.profile.has('hsetex.extended-args')) {
        return {
          value: parseValkeyHsetexArgs(key, input.slice(index)),
          nextIndex: input.length,
        }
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
          // Refused here, before the rest is read.
          parseInt64Token(timeToken)
          expiration = { kind: 'set', mode, time: timeToken }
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

      return {
        value: { key, condition, expiration, pairs: pairUp(rest) },
        nextIndex: input.length,
      }
    },
  )
}

function pairUp(tokens: readonly Buffer[]): FieldValuePair[] {
  const pairs: FieldValuePair[] = []
  for (let i = 0; i < tokens.length; i += 2) {
    pairs.push({ field: tokens[i], value: tokens[i + 1] })
  }
  return pairs
}

/**
 * Valkey looks for the first FIELDS, the key included, and reads the options
 * before it and then the count (valkey@9.0.0 t_hash.c:1194-1206). `args` starts
 * at the key.
 */
function parseValkeyHsetexArgs(
  key: Buffer,
  args: readonly Buffer[],
): HsetexArgs {
  const fieldsIndex = args.findIndex(
    (arg, i) =>
      i < args.length - 1 && asciiUpperCase(arg.toString()) === 'FIELDS',
  )
  if (fieldsIndex === -1) {
    throw errors.numFieldsInvalid()
  }

  const options = parseValkeyHsetexOptions(args.slice(1, fieldsIndex))
  const fieldCount = parseInt64Token(args[fieldsIndex + 1])
  const rest = args.slice(fieldsIndex + 2)
  if (fieldCount === 0n || fieldCount * 2n !== BigInt(rest.length)) {
    throw errors.numFieldsInvalid()
  }

  return { key, ...options, pairs: pairUp(rest) }
}

/**
 * `parseExtendedCommandArgumentsOrReply()` for HSETEX (valkey@9.0.0
 * server.c:7454): an unknown or conflicting option is a syntax error, and a
 * repeated one is taken, the last time winning.
 */
function parseValkeyHsetexOptions(
  options: readonly Buffer[],
): Pick<HsetexArgs, 'condition' | 'expiration'> {
  let condition: HsetexCondition | undefined
  let expiration: HsetexExpiration = { kind: 'clear' }

  for (let i = 0; i < options.length; i++) {
    const token = asciiUpperCase(options[i].toString())

    if (token === 'FNX' || token === 'FXX') {
      if (condition && condition !== token) throw errors.syntax()
      condition = token
      continue
    }

    if (token === 'KEEPTTL') {
      if (expiration.kind === 'set') throw errors.syntax()
      expiration = { kind: 'keepttl' }
      continue
    }

    const mode = hgetexExpireMode(token)
    const time = options[i + 1]
    const conflict =
      expiration.kind === 'keepttl' ||
      (expiration.kind === 'set' && expiration.mode !== mode)
    if (!mode || !time || conflict) throw errors.syntax()
    expiration = { kind: 'set', mode, time }
    i++
  }

  return { condition, expiration }
}

function parseHsetexFieldCount(token: Buffer): bigint {
  return parseInt64InRange(token, 1n, INT64_MAX, errors.invalidNumberOfFields)
}

function resolveHsetexPlan(
  expiration: HsetexExpiration,
  profile: CompatibilityProfile,
): HsetexPlan {
  if (expiration.kind === 'set') {
    return {
      kind: 'expireAt',
      at: hashExpireTimeToTimestamp(
        parseInt64Token(expiration.time),
        expiration.mode,
        'hsetex',
        profile,
      ),
    }
  }
  return expiration
}

function setexHashFields(
  args: HsetexArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  const { profile } = ctx.server
  // Valkey checks the type before it reads the expire time.
  if (profile.has('hsetex.extended-args')) ctx.db.readHash(args.key)

  // Resolve the target timestamp up front so an invalid expire time is
  // reported even when the condition would otherwise skip the write,
  // matching the HGETEX ordering.
  const plan = resolveHsetexPlan(args.expiration, profile)
  const now = Date.now()
  const rules = hashEncodingRules(ctx.server)

  // The condition check and the write share one updateHash call: TrackedHashData
  // (unlike the raw getHash() result) already knows how to check field
  // existence with expiry, and skipping any mutating call when the condition
  // fails means the framework never persists a hash for a previously-missing
  // key (see keyspace.ts's dirty/committed tracking).
  //
  // Real Redis propagates a time already past as the HDEL of the fields that
  // existed: nothing when there were none.
  const past = plan.kind === 'expireAt' && plan.at <= now
  const replaced = past ? countLiveFields(args, now, ctx) : 0
  const db = (event: string) => {
    const origin = ctx.db.withOrigin(event)
    return past && replaced === 0 ? origin.unpropagated() : origin
  }
  const conditionMet = db('hset').updateHash(args.key, hash => {
    if (args.condition) {
      const met = args.pairs.every(({ field }) => {
        const exists = hash.hasField(field)
        return args.condition === 'FNX' ? !exists : exists
      })
      if (!met) return false
    }

    // Valkey's HSETEX has no up-front conversion (valkey@9.0.0 t_hash.c:1264).
    if (!rules.fieldTtlHashtable) hash.prepareForAdd(args.pairs, rules)
    // An expire time replaces the old one below, not here.
    const keepTtl = plan.kind === 'keepttl' || plan.kind === 'expireAt'
    const options = { forceDirty: true, keepTtl }
    for (const { field, value } of args.pairs) {
      hash.setField(field, value, options, rules)
    }
    if (past) hash.announceOnReplica()
    return true
  })

  if (!conditionMet) {
    return integer(0)
  }

  // Real Redis announces the TTL as its own event after `hset`: `hexpire`,
  // or `hdel` (then `del` if the hash empties) for a time already past.
  if (plan.kind === 'expireAt') {
    db(past ? 'hdel' : 'hexpire').updateHash(args.key, hash => {
      hash.updateFieldTtls(rules, () => {
        for (const { field } of args.pairs) {
          if (past) hash.deleteField(field)
          else hash.setFieldExpiration(field, plan.at, rules)
        }
      })
      if (past) announceFieldDeletions(hash, replaced, profile)
    })
  }

  return integer(1)
}

function countLiveFields(
  { key, pairs }: HsetexArgs,
  now: number,
  ctx: RedisExecutionContext,
): number {
  const stored = ctx.db.readHash(key)?.fields
  const ids = new Set(pairs.map(({ field }) => field.toString('hex')))
  return Array.from(ids, id => stored?.get(id)).filter(
    field => field && (field.expiresAt === undefined || field.expiresAt > now),
  ).length
}

/** `count` fields were deleted for a time already past: see the gate. */
function announceFieldDeletions(
  hash: TrackedHashData,
  count: number,
  profile: CompatibilityProfile,
): void {
  const deletions = profile.has('hash.expired-fields-one-hdel') ? 1 : count
  hash.announceOnReplica(...Array<string>(deletions).fill('hdel'))
}

function persistHashFields(
  args: HashFieldsArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  const existingHash = ctx.db.readHash(args.key)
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

/**
 * HTTL and HPTTL, and HEXPIRETIME and HPEXPIRETIME, which are the same command
 * with a base time of 0 (`httlGenericCommand()`).
 */
function hashFieldTtls(
  args: HashRawArgs,
  ctx: RedisExecutionContext,
  mode: HashExpireMode,
): RedisResult {
  const { profile } = ctx.server
  let existingHash: StoredView<RedisHashData> | null
  let fields: Buffer[]
  if (profile.has('hash.field-ttl-count-first')) {
    fields = parseValkeyTimedFields(args.rawArgs)
    existingHash = ctx.db.readHash(args.key)
  } else {
    existingHash = ctx.db.readHash(args.key)
    fields = parseHashFields(args.rawArgs)
  }
  if (!existingHash) {
    return array(fields.map(() => RedisValue.integer(-2)))
  }

  const absolute = mode === 'unix-seconds' || mode === 'unix-milliseconds'
  const inSeconds = mode === 'seconds' || mode === 'unix-seconds'
  const toNearest = profile.has('hash.field-ttl-nearest-second')

  return ctx.db.updateHash(args.key, hash => {
    // One clock snapshot, taken before getField's own expiry check: a field
    // still live at that later check has expiresAt > now, so its TTL can
    // never round down to 0 between the two clock reads.
    const base = absolute ? 0 : Date.now()
    return array(
      fields.map(field => {
        const entry = hash.getField(field)
        if (!entry) {
          return RedisValue.integer(-2)
        }

        if (entry.expiresAt === undefined) {
          return RedisValue.integer(-1)
        }

        return RedisValue.integer(
          inSeconds
            ? hashFieldTtlSeconds(entry.expiresAt, base, toNearest)
            : ttlMilliseconds(entry.expiresAt, base),
        )
      }),
    )
  })
}

function createHashRawArgsSchema(min: number) {
  return t.custom<HashRawArgs>(
    { min, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const key = input[index]
      if (!key || input.length - index < min) {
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
  const hash = ctx.db.readHash(key)
  if (!hash) return missing()

  return ctx.db.updateHash(key, callback)
}

function expireHashFields(
  args: HashRawArgs,
  ctx: RedisExecutionContext,
  mode: HashExpireMode,
): RedisResult {
  const commandName = hashExpireCommandName(mode)
  const existingHash = ctx.db.readHash(args.key)
  const parsedArgs = parseHashExpireArgs(args.rawArgs, commandName)
  const expiresAt = hashExpireTimeToTimestamp(
    parsedArgs.time,
    mode,
    commandName,
    ctx.server.profile,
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
    let deleted = 0
    const expireField = (field: Buffer): RedisValue => {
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
        deleted++
        return RedisValue.integer(2)
      }

      hash.setFieldExpiration(field, expiresAt, rules)
      return RedisValue.integer(1)
    }
    const replies = hash.updateFieldTtls(rules, () =>
      array(parsedArgs.fields.map(expireField)),
    )
    if (deleted > 0) announceFieldDeletions(hash, deleted, ctx.server.profile)
    return replies
  })
}

function resolveHgetexPlan(
  expiration: HgetexExpiration,
  profile: CompatibilityProfile,
): HgetexPlan {
  if (expiration.kind === 'set') {
    return {
      kind: 'expireAt',
      at: hashExpireTimeToTimestamp(
        expiration.time,
        expiration.mode,
        'hgetex',
        profile,
      ),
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
  const plan = resolveHgetexPlan(args.expiration, ctx.server.profile)

  const existingHash = ctx.db.readHash(args.key)
  if (!existingHash) {
    return array(args.fields.map(() => RedisValue.bulkString(null)))
  }

  const now = Date.now()
  const rules = hashEncodingRules(ctx.server)
  const values = ctx.db
    .withOrigin(hgetexEvent(plan, now))
    .updateHash(args.key, hash => {
      let deleted = 0
      const readField = (field: Buffer): RedisValue => {
        const entry = hash.getField(field)
        const reply = RedisValue.bulkString(entry?.value ?? null)
        if (!entry) return reply

        if (plan.kind === 'persist') {
          hash.clearFieldExpiration(field)
        } else if (plan.kind === 'expireAt') {
          if (plan.at <= now) {
            hash.deleteField(field)
            deleted++
          } else {
            hash.setFieldExpiration(field, plan.at, rules)
          }
        }
        return reply
      }
      const readFields = () => args.fields.map(readField)
      const replies =
        plan.kind === 'keep'
          ? readFields()
          : hash.updateFieldTtls(rules, readFields)
      if (deleted > 0) announceFieldDeletions(hash, deleted, ctx.server.profile)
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
  profile: CompatibilityProfile,
): Int64 {
  const fullRange = profile.has('hash.field-expire-int64')
  if (value < 0n) {
    throw fullRange
      ? errors.invalidExpireTime(commandName)
      : new RedisCommandError('invalid expire time, must be >= 0')
  }

  const max = fullRange ? INT64_MAX : REDIS_HASH_FIELD_EXPIRE_MAX_ABS_MS

  const isSecondsMode = mode === 'seconds' || mode === 'unix-seconds'
  if (isSecondsMode && value > max / 1000n) {
    throw errors.invalidExpireTime(commandName)
  }

  const milliseconds = isSecondsMode ? value * 1000n : value
  const baseTime =
    mode === 'seconds' || mode === 'milliseconds' ? BigInt(Date.now()) : 0n

  if (milliseconds > max - baseTime) {
    throw errors.invalidExpireTime(commandName)
  }

  return exactInt64(milliseconds + baseTime)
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
  currentExpiresAt: Int64 | undefined,
  nextExpiresAt: Int64,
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

function fieldValuePair({
  field,
  value,
}: FieldValuePair): [RedisValue, RedisValue] {
  return [RedisValue.bulkString(field), RedisValue.bulkString(value)]
}

/**
 * HRANDFIELD with a count. A positive one replies distinct fields in insertion
 * order, the whole hash when it covers it; a negative one that many picks,
 * repeats included. WITHVALUES is a flat [field, value, ...] array on RESP2 and
 * an array of [field, value] pairs on RESP3, like sorted-set WITHSCORES.
 */
function randomFields(
  entries: FieldValuePair[],
  count: number,
  withValues: boolean,
): RedisValue {
  const sample = count < 0 ? entries : randomSample(entries, count)
  if (withValues) {
    const pairs = sample.map(fieldValuePair)
    return count < 0
      ? RedisValue.randomPairs(pairs, -count)
      : RedisValue.flatPairs(pairs)
  }

  const fields = sample.map(({ field }) => RedisValue.bulkString(field))
  return count < 0
    ? RedisValue.randomPicks(fields, -count)
    : RedisValue.array(fields)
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
  notifyEvent: 'hset',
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
    const existingHash = ctx.db.readHash(args.key)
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
    if (!ctx.db.readHash(args.key)) {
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
  schema: createHashRawArgsSchema(5),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => expireHashFields(args, ctx, 'seconds'),
})

export const hpexpireCommand = defineCommand({
  name: 'hpexpire',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(5),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => expireHashFields(args, ctx, 'milliseconds'),
})

export const hexpireatCommand = defineCommand({
  name: 'hexpireat',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(5),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => expireHashFields(args, ctx, 'unix-seconds'),
})

export const hpexpireatCommand = defineCommand({
  name: 'hpexpireat',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(5),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => expireHashFields(args, ctx, 'unix-milliseconds'),
})

export const httlCommand = defineCommand({
  name: 'httl',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(4),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => hashFieldTtls(args, ctx, 'seconds'),
})

export const hpttlCommand = defineCommand({
  name: 'hpttl',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(4),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => hashFieldTtls(args, ctx, 'milliseconds'),
})

export const hexpiretimeCommand = defineCommand({
  name: 'hexpiretime',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(4),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => hashFieldTtls(args, ctx, 'unix-seconds'),
})

export const hpexpiretimeCommand = defineCommand({
  name: 'hpexpiretime',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(4),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => hashFieldTtls(args, ctx, 'unix-milliseconds'),
})

export const hmsetCommand = defineCommand({
  name: 'hmset',
  notifyEvent: 'hset',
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
        if (args.count === undefined) {
          // entries() first: the walk it starts also skips a field that
          // expires by the time `size` is read.
          const entry = randomElement(hash.entries(), hash.size)
          return bulk(entry?.field ?? null)
        }

        const entries = Array.from(hash.entries())
        if (entries.length === 0) return array([])

        return RedisResult.create(
          randomFields(entries, args.count, args.withValues),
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
      // Propagated as HSET.
      hash.announceOnReplica('hset')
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
  hexpiretimeCommand,
  hpexpiretimeCommand,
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

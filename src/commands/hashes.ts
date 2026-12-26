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
import type { RandomSource } from '../core/random-source'
import type { RedisExecutionContext } from '../core/redis-context'
import {
  RedisCommandError,
  WrongNumberOfArgumentsError,
  WrongTypeRedisError,
  errors,
} from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import type { RedisServerState } from '../state'
import type { HashEncodingRules } from '../state/hash-encoding'
import type { SignalOrder } from '../state/signal-order'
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
  expiresAt: Int64
  options: readonly HashExpireOption[]
  fields: Buffer[]
}
type HgetexPlan =
  { kind: 'keep' } | { kind: 'persist' } | { kind: 'expireAt'; at: Int64 }
type HgetexArgs = {
  plan: HgetexPlan
  fields: Buffer[]
}
type HsetexCondition = 'FNX' | 'FXX'
type HashExpireTime = { mode: HashExpireMode; time: Buffer }
type HsetexPlan =
  { kind: 'clear' } | { kind: 'keepttl' } | { kind: 'expireAt'; at: Int64 }
type HsetexArgs = {
  key: Buffer
  condition: HsetexCondition | undefined
  plan: HsetexPlan
  pairs: FieldValuePair[]
  /** `numfields`, which on Valkey can differ from the number of pairs. */
  fieldCount: bigint
}

/** Redis' HFE_MAX_ABS_TIME_MSEC; Valkey's limit is INT64_MAX (#665). */
const REDIS_HASH_FIELD_EXPIRE_MAX_ABS_MS = 0x0000ffffffffffffn >> 2n
const INT32_MAX = 2n ** 31n - 1n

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

/** `FIELDS numfields field [field ...]`, as Redis checks it. */
function parseHashFields(rawArgs: readonly Buffer[]): Buffer[] {
  if (asciiUpperToken(rawArgs[0]) !== 'FIELDS') {
    throw errors.fieldsArgumentMissing()
  }
  // `HGETEX key EX 5 FIELDS`: Redis reads past its last argument here, so its
  // reply is this one or the mismatch.
  if (!rawArgs[1]) throw errors.numFieldsNotPositive()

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

/**
 * HSETEX, HGETEX and the HEXPIRE family on Valkey: the first FIELDS from index
 * `from` on, the options between `args[0]` and it, and only then the count
 * (valkey@9.0.0 t_hash.c:1194, 1376, 1633). Without a FIELDS the options are
 * not looked at. The count times `argsPerField` is an int64 that can wrap, so
 * HSETEX takes some negative counts (:1203) (#909).
 */
function parseValkeyFields<TOptions>(
  args: readonly Buffer[],
  from: 0 | 1,
  argsPerField: 1 | 2,
  parseOptions: (options: readonly Buffer[]) => TOptions,
): { options: TOptions; rest: Buffer[]; fieldCount: bigint } {
  const fieldsIndex = args.findIndex(
    (arg, i) =>
      i >= from && i < args.length - 1 && asciiUpperToken(arg) === 'FIELDS',
  )
  if (fieldsIndex === -1) {
    throw errors.numFieldsInvalid()
  }

  const options = parseOptions(args.slice(1, fieldsIndex))
  const fieldCount = parseInt64Token(args[fieldsIndex + 1])
  const rest = args.slice(fieldsIndex + 2)
  const argCount = BigInt.asIntN(64, fieldCount * BigInt(argsPerField))
  if (fieldCount === 0n || argCount !== BigInt(rest.length)) {
    throw errors.numFieldsInvalid()
  }

  return { options, rest, fieldCount }
}

/** Redis looks at one option, and reads its time before the fields. */
function parseHgetexArgs(
  rawArgs: readonly Buffer[],
  profile: CompatibilityProfile,
  now: number,
): HgetexArgs {
  const token = asciiUpperToken(rawArgs[0])
  if (token === 'PERSIST') {
    return {
      plan: { kind: 'persist' },
      fields: parseHashFields(rawArgs.slice(1)),
    }
  }

  const mode = hashExpireMode(token)
  if (!mode) {
    return { plan: { kind: 'keep' }, fields: parseHashFields(rawArgs) }
  }

  const at = resolveHashExpireTime(
    { mode, time: rawArgs[1] },
    'hgetex',
    profile,
    now,
  )
  return {
    plan: { kind: 'expireAt', at },
    fields: parseHashFields(rawArgs.slice(2)),
  }
}

function hashExpireMode(token: string | undefined): HashExpireMode | undefined {
  if (token === 'EX') return 'seconds'
  if (token === 'PX') return 'milliseconds'
  if (token === 'EXAT') return 'unix-seconds'
  if (token === 'PXAT') return 'unix-milliseconds'
  return undefined
}

/**
 * `hsetexParseArgs()` (redis@8.0.0 t_hash.c:2258): one pass from left to right,
 * which refuses each argument, an expire time included, before it reads the
 * next. The arity leaves room for no option without its value here.
 */
function parseHsetexArgs(
  { key, rawArgs }: HashRawArgs,
  profile: CompatibilityProfile,
  now: number,
): HsetexArgs {
  let condition: HsetexCondition | undefined
  let plan: HsetexPlan | undefined
  let cursor = 0

  while (cursor < rawArgs.length) {
    const token = asciiUpperToken(rawArgs[cursor])
    if (token === 'FIELDS') break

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

    const mode = hashExpireMode(token)
    if (!mode && token !== 'KEEPTTL') {
      throw new RedisCommandError(`unknown argument: ${rawArgs[cursor]}`)
    }
    if (plan) throw errors.hashFieldExpireOptionConflict()
    if (!mode) {
      plan = { kind: 'keepttl' }
      cursor += 1
      continue
    }

    const time = rawArgs[cursor + 1]
    const at = resolveHashExpireTime({ mode, time }, 'hsetex', profile, now)
    plan = { kind: 'expireAt', at }
    cursor += 2
  }

  // FIELDS, its count, and at least one field with its value.
  if (rawArgs.length - cursor < 4) {
    throw new WrongNumberOfArgumentsError('hsetex')
  }
  const fieldCount = parseHsetexFieldCount(rawArgs[cursor + 1])
  const rest = rawArgs.slice(cursor + 2)
  if (BigInt(rest.length) !== fieldCount * 2n) {
    throw new WrongNumberOfArgumentsError('hsetex')
  }

  return {
    key,
    condition,
    plan: plan ?? { kind: 'clear' },
    pairs: pairUp(rest),
    fieldCount,
  }
}

function pairUp(tokens: readonly Buffer[]): FieldValuePair[] {
  const pairs: FieldValuePair[] = []
  for (let i = 0; i < tokens.length; i += 2) {
    pairs.push({ field: tokens[i], value: tokens[i + 1] })
  }
  return pairs
}

/**
 * Valkey takes the key for FIELDS too, and checks the type before it reads the
 * expire time.
 */
function readValkeyHsetexArgs(
  { key, rawArgs }: HashRawArgs,
  ctx: RedisExecutionContext,
  now: number,
): HsetexArgs {
  const { options, rest, fieldCount } = parseValkeyFields(
    [key, ...rawArgs],
    0,
    2,
    tokens => parseValkeyExtendedOptions(tokens, 'KEEPTTL'),
  )
  ctx.db.readHash(key)

  const { condition, flag, expire } = options
  const fields = { key, condition, pairs: pairUp(rest), fieldCount }
  if (!expire) {
    return { ...fields, plan: { kind: flag ? 'keepttl' : 'clear' } }
  }

  const { profile } = ctx.server
  const at = resolveHashExpireTime(expire, 'hsetex', profile, now)
  return { ...fields, plan: { kind: 'expireAt', at } }
}

/**
 * `parseExtendedCommandArgumentsOrReply()` (valkey@9.0.0 server.c:7454) for
 * HSETEX, whose `flagName` is KEEPTTL, and HGETEX, where it is PERSIST: an
 * unknown or conflicting option is a syntax error, and a repeated one is taken,
 * the last time winning.
 */
function parseValkeyExtendedOptions(
  options: readonly Buffer[],
  flagName: 'KEEPTTL' | 'PERSIST',
): { condition?: HsetexCondition; flag: boolean; expire?: HashExpireTime } {
  let condition: HsetexCondition | undefined
  let flag = false
  let expire: HashExpireTime | undefined

  for (let i = 0; i < options.length; i++) {
    const token = asciiUpperCase(options[i].toString())

    if (flagName === 'KEEPTTL' && (token === 'FNX' || token === 'FXX')) {
      if (condition && condition !== token) throw errors.syntax()
      condition = token
      continue
    }

    if (token === flagName) {
      if (expire) throw errors.syntax()
      flag = true
      continue
    }

    const mode = hashExpireMode(token)
    const time = options[i + 1]
    const conflict = flag || (expire && expire.mode !== mode)
    if (!mode || !time || conflict) throw errors.syntax()
    expire = { mode, time }
    i++
  }

  return { condition, flag, expire }
}

/** Redis caps it at INT_MAX (redis@8.0.0 t_hash.c:2275). */
function parseHsetexFieldCount(token: Buffer): bigint {
  return parseInt64InRange(token, 1n, INT32_MAX, errors.invalidNumberOfFields)
}

function setexHashFields(
  rawArgs: HashRawArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  const { profile } = ctx.server
  // An invalid expire time is refused here, whether or not the condition would
  // skip the write.
  const now = ctx.server.clock.now()
  const args = profile.has('hsetex.extended-args')
    ? readValkeyHsetexArgs(rawArgs, ctx, now)
    : parseHsetexArgs(rawArgs, profile, now)
  const { plan } = args
  const rules = hashEncodingRules(ctx.server)
  const past =
    plan.kind === 'expireAt' && ctx.server.deletesAtDeadline(plan.at, now)
  // Without a pair there is nothing to set either.
  const setsNothing = args.pairs.length === 0
  if (setsNothing || (past && profile.has('hash.past-time-expires'))) {
    return expireHsetexFields(args, ctx)
  }

  // The condition check and the write share one updateHash call: TrackedHashData
  // (unlike the raw getHash() result) already knows how to check field
  // existence with expiry, and skipping any mutating call when the condition
  // fails means the framework never persists a hash for a previously-missing
  // key (see keyspace.ts's dirty/committed tracking).
  //
  // Real Redis propagates a time already past as the HDEL of the fields that
  // existed: nothing when there were none.
  const replaced = past ? countLiveFields(args, now, ctx) : 0
  const hsetDb = ctx.db
    .withOrigin('hset')
    .signalling(hsetexSignal(plan, profile))
  const conditionMet = (past ? hsetDb.unpropagated() : hsetDb).updateHash(
    args.key,
    hash => {
      if (!meetsHsetexCondition(hash, args)) return false

      // Valkey's HSETEX has no up-front conversion (valkey@9.0.0 t_hash.c:1264).
      if (!rules.fieldTtlHashtable) hash.prepareForAdd(args.pairs, rules)
      // An expire time replaces the old one below, not here.
      const keepTtl = plan.kind === 'keepttl' || plan.kind === 'expireAt'
      const options = { forceDirty: true, keepTtl }
      for (const { field, value } of args.pairs) {
        hash.setField(field, value, options, rules)
      }
      return true
    },
  )

  if (!conditionMet) {
    return integer(0)
  }

  // Real Redis announces the TTL as its own event after `hset`: `hexpire`,
  // or `hdel` (then `del` if the hash empties) for a time already past.
  if (plan.kind === 'expireAt') {
    const expireDb = ctx.db.withOrigin(past ? 'hdel' : 'hexpire')
    const unpropagated = past && replaced === 0
    const db = unpropagated ? expireDb.unpropagated() : expireDb
    db.updateHash(args.key, hash => {
      hash.updateFieldTtls(rules, () => {
        for (const { field } of args.pairs) {
          if (past) hash.deleteField(field)
          else hash.setFieldExpiration(field, plan.at, rules)
        }
      })
      if (past) announceFieldDeletions(hash, replaced, profile)
    })
  }

  return hsetexReply(args, args.pairs.length)
}

/** When HSETEX signals the key: Valkey after `hset` and the `hexpire` after it. */
function hsetexSignal(
  plan: HsetexPlan,
  profile: CompatibilityProfile,
): SignalOrder {
  if (!profile.has('signal.hash-ttl-events-first')) return 'first'
  return plan.kind === 'expireAt' ? 'none' : 'last'
}

/** 1 only when it changed as many fields as `numfields` says. */
function hsetexReply({ fieldCount }: HsetexArgs, changed: number): RedisResult {
  return integer(BigInt(changed) === fieldCount ? 1 : 0)
}

function meetsHsetexCondition(
  hash: TrackedHashData,
  { condition, pairs }: HsetexArgs,
): boolean {
  if (!condition) return true
  if (condition === 'FXX' && hash.size === 0) return false
  return pairs.every(
    ({ field }) => hash.hasField(field) === (condition === 'FXX'),
  )
}

/**
 * Valkey's HSETEX with a time already past sets nothing: it deletes the fields
 * that exist, and replies 1 only when that is as many as it was given. It adds
 * a missing key before that and never removes it again
 * (valkey@9.0.0 t_hash.c:1248, 1256, 1307, 1320).
 */
function expireHsetexFields(
  args: HsetexArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  const { key, pairs } = args
  const deleted = ctx.db.withOrigin('hexpired').updateHash(key, hash => {
    if (!meetsHsetexCondition(hash, args)) return null

    const { length } = pairs.filter(({ field }) => hash.deleteField(field))
    if (length > 0) announceFieldDeletions(hash, length, ctx.server.profile)
    return length
  })
  if (deleted === null) return integer(0)

  if (deleted === 0) ctx.db.addEmptyHash(key)
  return hsetexReply(args, deleted)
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
  args: HashRawArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  const { key, rawArgs } = args
  const fieldsFirst = ctx.server.profile.has('hash.field-args-first')
  const parsed = fieldsFirst && parseValkeyCountedFields(rawArgs)

  const type = ctx.db.getType(key)
  if (parsed && type !== null && type !== 'hash') {
    // The array is started before the lookup, so the error is all of it.
    const { message, code } = new WrongTypeRedisError()
    const error = RedisValue.error(message, code)
    return RedisResult.create(RedisValue.shortArray([error], parsed.length))
  }

  const existingHash = ctx.db.readHash(key)
  const fields = parsed || parseHashFields(rawArgs)
  if (!existingHash) {
    return array(fields.map(() => RedisValue.integer(-2)))
  }

  return ctx.db.updateHash(key, hash => {
    return array(
      fields.map(field => {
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

/** Valkey counts the fields first; Redis looks the hash up first. */
function checkFieldTtlArgs(
  { rawArgs }: HashRawArgs,
  ctx: RedisExecutionContext,
): void {
  if (ctx.server.profile.has('hash.field-ttl-count-first')) {
    parseValkeyTimedFields(rawArgs)
  }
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
  // The wrong type is refused ahead of a bad count on Redis; on Valkey
  // checkFieldTtlArgs has already refused the count.
  const existingHash = ctx.db.readHash(args.key)
  const fields = profile.has('hash.field-ttl-count-first')
    ? parseValkeyTimedFields(args.rawArgs)
    : parseHashFields(args.rawArgs)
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
    const base = absolute ? 0 : ctx.server.clock.now()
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

/**
 * HPERSIST and HGETDEL on Valkey, which does not look at the FIELDS keyword
 * (valkey@9.0.0 t_hash.c:1764, valkey@9.1.0 t_hash.c:1155).
 */
function parseValkeyCountedFields(rawArgs: readonly Buffer[]): Buffer[] {
  const fieldCount = parseInt64Token(rawArgs[1])
  const fields = rawArgs.slice(2)
  if (fieldCount !== BigInt(fields.length)) {
    throw errors.numFieldsInvalid()
  }
  return fields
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

/** Redis checks the time, its range included, before the rest. */
function parseHashExpireArgs(
  rawArgs: readonly Buffer[],
  commandName: string,
  resolveTime: (time: Buffer) => Int64,
): ParsedHashExpireArgs {
  const expiresAt = resolveTime(rawArgs[0])
  let cursor = 1

  const options: HashExpireOption[] = []
  const maybeOption = asciiUpperCase(rawArgs[cursor].toString())
  if (isHashExpireOption(maybeOption)) {
    options.push(maybeOption)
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

  return { expiresAt, options, fields }
}

/** The options may be combined, and the time is read last. */
function parseValkeyHashExpireArgs(
  rawArgs: readonly Buffer[],
  resolveTime: (time: Buffer) => Int64,
): ParsedHashExpireArgs {
  const { options, rest } = parseValkeyFields(
    rawArgs,
    1,
    1,
    parseValkeyHashExpireOptions,
  )
  return { expiresAt: resolveTime(rawArgs[0]), options, fields: rest }
}

/** `parseExtendedExpireArgumentsOrReply()`, valkey@9.0.0 expire.c:679. */
function parseValkeyHashExpireOptions(
  tokens: readonly Buffer[],
): HashExpireOption[] {
  const options = tokens.map(token => {
    const option = asciiUpperCase(token.toString())
    if (!isHashExpireOption(option)) throw errors.unsupportedOption(token)
    return option
  })

  if (options.includes('NX') && options.some(option => option !== 'NX')) {
    throw errors.expireNxXxGtLtConflict()
  }
  if (options.includes('GT') && options.includes('LT')) {
    throw errors.expireGtLtConflict()
  }
  return options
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
  const { profile } = ctx.server
  const commandName = hashExpireCommandName(mode)
  const argsFirst = profile.has('hash.field-args-first')
  // Redis looks at the type before anything else, Valkey after everything.
  if (!argsFirst) ctx.db.readHash(args.key)
  const now = ctx.server.clock.now()
  const resolveTime = (time: Buffer) =>
    resolveHashExpireTime({ mode, time }, commandName, profile, now)
  const { expiresAt, options, fields } = argsFirst
    ? parseValkeyHashExpireArgs(args.rawArgs, resolveTime)
    : parseHashExpireArgs(args.rawArgs, commandName, resolveTime)
  const existingHash = ctx.db.readHash(args.key)
  // Valkey deletes for a time already past whatever the options say
  // (valkey@9.0.0 t_hash.c:1677).
  const past = ctx.server.deletesAtDeadline(expiresAt, now)
  const conditions = argsFirst && past ? [] : options

  if (!existingHash) {
    return array(fields.map(() => RedisValue.integer(-2)))
  }

  // Real Redis publishes every variant (HEXPIRE/HPEXPIRE/HEXPIREAT/
  // HPEXPIREAT) as `hexpire`, and a time already past — which deletes the
  // fields — as `hdel` or `hexpired` (then `del` if the hash empties).
  const origin = past ? pastTimeEvent(profile) : 'hexpire'
  const rules = hashEncodingRules(ctx.server)
  return ctx.db.withOrigin(origin).updateHash(args.key, hash => {
    let deleted = 0
    const expireField = (field: Buffer): RedisValue => {
      const entry = hash.getField(field)
      if (!entry) {
        return RedisValue.integer(-2)
      }

      const applies = conditions.every(option =>
        shouldApplyHashExpire(entry.expiresAt, expiresAt, option),
      )
      if (!applies) {
        return RedisValue.integer(0)
      }

      if (past) {
        hash.deleteField(field)
        deleted++
        return RedisValue.integer(2)
      }

      hash.setFieldExpiration(field, expiresAt, rules)
      return RedisValue.integer(1)
    }
    const replies = hash.updateFieldTtls(rules, () =>
      array(fields.map(expireField)),
    )
    if (deleted > 0) announceFieldDeletions(hash, deleted, profile)
    return replies
  })
}

/** Valkey reads the time after the type check, the rest before it. */
function readValkeyHgetexArgs(
  { key, rawArgs }: HashRawArgs,
  ctx: RedisExecutionContext,
): HgetexArgs {
  const { options, rest: fields } = parseValkeyHgetexFields({ key, rawArgs })
  ctx.db.readHash(key)

  const { flag, expire } = options
  if (!expire) return { plan: { kind: flag ? 'persist' : 'keep' }, fields }

  const at = resolveHashExpireTime(
    expire,
    'hgetex',
    ctx.server.profile,
    ctx.server.clock.now(),
  )
  return { plan: { kind: 'expireAt', at }, fields }
}

const parseValkeyHgetexFields = ({ key, rawArgs }: HashRawArgs) =>
  parseValkeyFields([key, ...rawArgs], 0, 1, tokens =>
    parseValkeyExtendedOptions(tokens, 'PERSIST'),
  )

/** Valkey reads the options and the fields ahead of its lookup. */
function checkHgetexArgs(args: HashRawArgs, ctx: RedisExecutionContext): void {
  if (ctx.server.profile.has('hash.field-args-first')) {
    parseValkeyHgetexFields(args)
  }
}

function getexHashFields(
  args: HashRawArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  const { profile } = ctx.server
  const argsFirst = profile.has('hash.field-args-first')
  if (!argsFirst) ctx.db.readHash(args.key)
  const { plan, fields } = argsFirst
    ? readValkeyHgetexArgs(args, ctx)
    : parseHgetexArgs(args.rawArgs, profile, ctx.server.clock.now())

  const existingHash = ctx.db.readHash(args.key)
  if (!existingHash) {
    return array(fields.map(() => RedisValue.bulkString(null)))
  }

  const now = ctx.server.clock.now()
  const rules = hashEncodingRules(ctx.server)
  const past =
    plan.kind === 'expireAt' && ctx.server.deletesAtDeadline(plan.at, now)
  const eventDb = ctx.db.withOrigin(hgetexEvent(plan, past, profile))
  // Redis signals its `hpersist` first, unlike that of HPERSIST.
  const db = profile.has('signal.hash-ttl-events-first')
    ? eventDb
    : eventDb.signalling('first')
  const values = db.updateHash(args.key, hash => {
    let deleted = 0
    const readField = (field: Buffer): RedisValue => {
      const entry = hash.getField(field)
      const reply = RedisValue.bulkString(entry?.value ?? null)
      if (!entry) return reply

      if (plan.kind === 'persist') {
        hash.clearFieldExpiration(field)
      } else if (plan.kind === 'expireAt') {
        if (past) {
          hash.deleteField(field)
          deleted++
        } else {
          hash.setFieldExpiration(field, plan.at, rules)
        }
      }
      return reply
    }
    const readFields = () => fields.map(readField)
    const replies =
      plan.kind === 'keep'
        ? readFields()
        : hash.updateFieldTtls(rules, readFields)
    if (deleted > 0) announceFieldDeletions(hash, deleted, profile)
    return replies
  })

  return array(values)
}

// HGETEX's keyspace event is the operation it performs: `hpersist`, `hexpire`,
// or `hdel` / `hexpired` (then `del` if the hash empties) for an expiry already
// past. A plain HGETEX changes nothing, so its name is never published.
function hgetexEvent(
  plan: HgetexPlan,
  past: boolean,
  profile: CompatibilityProfile,
): string {
  if (plan.kind === 'persist') return 'hpersist'
  if (plan.kind === 'expireAt') {
    return past ? pastTimeEvent(profile) : 'hexpire'
  }
  return 'hgetex'
}

/** The event of fields deleted for a time already past. */
function pastTimeEvent(profile: CompatibilityProfile): string {
  return profile.has('hash.past-time-expires') ? 'hexpired' : 'hdel'
}

function resolveHashExpireTime(
  { mode, time }: HashExpireTime,
  commandName: string,
  profile: CompatibilityProfile,
  now: number,
): Int64 {
  return hashExpireTimeToTimestamp(
    parseInt64Token(time),
    mode,
    commandName,
    profile,
    now,
  )
}

function hashExpireTimeToTimestamp(
  value: bigint,
  mode: HashExpireMode,
  commandName: string,
  profile: CompatibilityProfile,
  now: number,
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
    mode === 'seconds' || mode === 'milliseconds' ? BigInt(now) : 0n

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
  option: HashExpireOption,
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

  return currentExpiresAt === undefined || nextExpiresAt < currentExpiresAt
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
  random: RandomSource,
): RedisValue {
  const sample = count < 0 ? entries : randomSample(entries, count, random)
  if (withValues) {
    const pairs = sample.map(fieldValuePair)
    return count < 0
      ? RedisValue.randomPairs(pairs, -count, random)
      : RedisValue.flatPairs(pairs)
  }

  const fields = sample.map(({ field }) => RedisValue.bulkString(field))
  return count < 0
    ? RedisValue.randomPicks(fields, -count, random)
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
    ctx.db.updateHash(args.key, hash => {
      for (const field of args.fields) {
        if (hash.deleteField(field)) deleted++
      }
    })
    return integer(deleted)
  },
})

export const hgetdelCommand = defineCommand({
  name: 'hgetdel',
  since: HGETDEL_SINCE,
  schema: createHashRawArgsSchema(4),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    // Redis looks at the type before the fields, Valkey after them.
    const fieldsFirst = ctx.server.profile.has('hash.field-args-first')
    const parsed = fieldsFirst && parseValkeyCountedFields(args.rawArgs)
    const existingHash = ctx.db.readHash(args.key)
    const fields = parsed || parseHashFields(args.rawArgs)
    if (!existingHash) {
      return array(fields.map(() => RedisValue.bulkString(null)))
    }

    // Real Redis publishes HGETDEL as `hdel` (then `del` if the hash empties).
    const values = ctx.db.withOrigin('hdel').updateHash(args.key, hash => {
      const replies: RedisValue[] = []
      for (const field of fields) {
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
  schema: createHashRawArgsSchema(4),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  checkBeforeLookup: checkHgetexArgs,
  execute: getexHashFields,
})

export const hsetexCommand = defineCommand({
  name: 'hsetex',
  since: HSETEX_SINCE,
  schema: createHashRawArgsSchema(5),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: setexHashFields,
})

export const hpersistCommand = defineCommand({
  name: 'hpersist',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(4),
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
  checkBeforeLookup: checkFieldTtlArgs,
  execute: (args, ctx) => hashFieldTtls(args, ctx, 'seconds'),
})

export const hpttlCommand = defineCommand({
  name: 'hpttl',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(4),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  checkBeforeLookup: checkFieldTtlArgs,
  execute: (args, ctx) => hashFieldTtls(args, ctx, 'milliseconds'),
})

export const hexpiretimeCommand = defineCommand({
  name: 'hexpiretime',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(4),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  checkBeforeLookup: checkFieldTtlArgs,
  execute: (args, ctx) => hashFieldTtls(args, ctx, 'unix-seconds'),
})

export const hpexpiretimeCommand = defineCommand({
  name: 'hpexpiretime',
  since: HASH_FIELD_EXPIRATION_SINCE,
  schema: createHashRawArgsSchema(4),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  checkBeforeLookup: checkFieldTtlArgs,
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
    const reply = withExistingHash(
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
    // Valkey's HMGET deletes an empty hash (valkey@9.0.0 t_hash.c:1013).
    ctx.db.dropEmptyHash(args.key)
    return reply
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
    const { random } = ctx.server
    return withExistingHash(
      ctx,
      args.key,
      () => (args.count === undefined ? bulk(null) : array([])),
      hash => {
        if (args.count === undefined) {
          const { fields, size } = hash.drawable()
          const entry = randomElement(fields, size, random)
          return bulk(entry?.field ?? null)
        }

        // An import source sees expired fields, but only a reply made from the
        // whole hash has them (`hrandfieldWithCountCommand()`, valkey@9.0.0
        // t_hash.c:1884).
        const drawn = args.count <= 1 || args.count * 3 <= hash.size
        const entries = Array.from(
          drawn ? hash.drawable().fields : hash.entries(),
        )
        if (entries.length === 0) return array([])

        return RedisResult.create(
          randomFields(entries, args.count, args.withValues, random),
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
        { forceDirty: true, expiresAt: entry?.expiresAt },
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
      hash.prepareReplicasForAdd([{ field: args.field, value: valueBuf }])
      hash.setField(
        args.field,
        valueBuf,
        { forceDirty: true, expiresAt: entry?.expiresAt },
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

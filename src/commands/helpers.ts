import { RedisValue } from '../core/redis-value'
import { RedisResult } from '../core/redis-result'
import { deferredLength } from '../core/deferred-length'
import {
  formatRedisDouble,
  type DoubleFormatProfile,
} from '../core/double-format'
import {
  INT64_MAX,
  INT64_MIN,
  addInt64,
  clampInt64,
  exactInt64,
  parseInt64,
  type Int64,
} from '../core/int64'
import { WrongTypeRedisError, errors } from '../core/redis-error'
import type { CompatibilityProfile } from '../core/compatibility'
import type { RandomSource } from '../core/random-source'
import type { RedisDataTypeName, RedisDatabase } from '../state'

export function ok(): RedisResult {
  return RedisResult.ok()
}

export function bulk(value: Buffer | null): RedisResult {
  return RedisResult.create(RedisValue.bulkString(value))
}

export function integer(value: number | bigint): RedisResult {
  return RedisResult.create(RedisValue.integer(value))
}

// A score as text, for replies that carry it as a plain bulk string (ZSCAN).
// Same profile-aware spelling as a `double` reply (#451), `-0` included.
export function scoreBuffer(
  score: number,
  profile: DoubleFormatProfile,
): Buffer {
  return Buffer.from(formatRedisDouble(score, profile))
}

// A sorted-set score reply. Protocol-aware: a bulk string on RESP2 (matching
// scoreBuffer) and a `,double` on RESP3 — the shape real Redis uses for
// ZSCORE/ZINCRBY/WITHSCORES scores. A stored `-0` is spelled `-0`, as Redis
// does; whether a sorted set keeps one is up to its encoding
// (state/zset-encoding.ts, #512).
export function scoreValue(score: number): RedisValue {
  return RedisValue.double(score)
}

// member/score pairs for WITHSCORES-style replies: flat [m, s, ...] on RESP2,
// nested [[m, s], ...] on RESP3, with scores as RESP3 doubles.
export function scorePairs(
  members: readonly { member: Buffer; score: number }[],
): RedisValue {
  return RedisValue.flatPairs(members.map(scorePair))
}

export function scorePair(entry: {
  member: Buffer
  score: number
}): [RedisValue, RedisValue] {
  return [RedisValue.bulkString(entry.member), scoreValue(entry.score)]
}

export function simpleString(value: string): RedisResult {
  return RedisResult.create(RedisValue.simpleString(value))
}

/** `addReplyVerbatim(..., "txt")`: a verbatim string, on RESP2 a bulk one. */
export function verbatimText(text: string | Buffer): RedisResult {
  const bytes = typeof text === 'string' ? Buffer.from(text) : text
  return RedisResult.create(RedisValue.verbatim('txt', bytes))
}

export function array(items: RedisValue[]): RedisResult {
  return RedisResult.create(RedisValue.array(items))
}

/** An {@link array} whose length the server fills in last. */
export function deferredArray(items: RedisValue[]): RedisResult {
  return RedisResult.create(deferredLength(RedisValue.array(items)))
}

/** A RESP3 set (`~`); a plain array (`*`) on RESP2. */
export function setReply(items: RedisValue[]): RedisResult {
  return RedisResult.create(RedisValue.set(items))
}

/**
 * A container's HELP reply, as real Redis' `addReplyHelp` builds it: the
 * container's own lines followed by the `HELP` entry every container appends,
 * all as status lines (`+...`). The entry reads `Prints this help.` through
 * 7.0 and `Print this help.` from Redis 7.2 / Valkey 7.2.
 */
export function helpReply(
  lines: readonly string[],
  profile: CompatibilityProfile,
): RedisResult {
  const footer = profile.has('reply.help-print-wording')
    ? '    Print this help.'
    : '    Prints this help.'
  return array(
    [...lines, 'HELP', footer].map(line => RedisValue.simpleString(line)),
  )
}

/**
 * Delete a key because a command gave it a deadline already past (SET,
 * GETEX EXAT / PXAT, the EXPIRE family). Published as `del`, or as
 * `expired` (class `x`) from Valkey 8.1 (#527).
 */
export function deleteForPastDeadline(
  db: RedisDatabase,
  key: Buffer,
  profile: CompatibilityProfile,
): boolean {
  return profile.has('notify.past-deadline-expired-event')
    ? db.expireNow(key)
    : db.delete(key)
}

export function ensureStringOrMissing(
  db: RedisDatabase,
  key: Buffer,
): Buffer | null {
  const type = db.getType(key)
  if (type === null) {
    return null
  }

  if (type !== 'string') {
    throw new WrongTypeRedisError()
  }

  return db.readString(key)
}

export function typeName(type: RedisDataTypeName | null): string {
  return type ?? 'none'
}

// Key-level TTL (TTL): Redis rounds remaining time to the nearest second
// ((ms+500)/1000), not ceil/floor — matches EXPIRETIME and real TTL behavior.
export function keyTtlSeconds(expiresAt: Int64, now: number): Int64 {
  return roundToSeconds(ttlMilliseconds(expiresAt, now))
}

/** Milliseconds to the nearest second, as Redis rounds: `(ms + 500) / 1000`. */
export function roundToSeconds(ms: Int64): Int64 {
  return typeof ms === 'number'
    ? Math.round(ms / 1000)
    : exactInt64((ms + 500n) / 1000n)
}

// Hash-field TTL (HTTL, and HEXPIRETIME with `now` 0): Redis rounds *up* to the
// next second ((ms+999)/1000), so any sub-second remainder reports 1, not 0
// (#432). Valkey rounds to the nearest one, as for a key (#651).
export function hashFieldTtlSeconds(
  expiresAt: Int64,
  now: number,
  toNearest: boolean,
): Int64 {
  const ms = ttlMilliseconds(expiresAt, now)
  if (toNearest) return roundToSeconds(ms)
  return exactInt64((BigInt(ms) + 999n) / 1000n)
}

export function ttlMilliseconds(expiresAt: Int64, now: number): Int64 {
  const remaining = addInt64(expiresAt, -now)
  return remaining > 0 ? remaining : 0
}

export { INT64_MAX, INT64_MIN } from '../core/int64'

/**
 * Parse a token as a signed 64-bit integer, exactly
 * (`getLongLongFromObjectOrReply`). A command with its own wording for a bad
 * token passes the error; the default is `value is not an integer or out of
 * range`.
 */
export function parseInt64Token(
  token: Buffer,
  createError: () => Error = errors.expectedInteger,
): bigint {
  const value = parseInt64(token.toString())
  if (value === undefined) {
    throw createError()
  }

  return value
}

/**
 * {@link parseInt64Token} within `min..max`, one error for everything else
 * (`getRangeLongFromObjectOrReply` with a message).
 */
export function parseInt64InRange(
  token: Buffer,
  min: bigint,
  max: bigint,
  createError: () => Error,
): bigint {
  const value = parseInt64Token(token, createError)
  if (value < min || value > max) {
    throw createError()
  }

  return value
}

/**
 * {@link parseInt64Token} for an index or a count: clamped to the safe integer
 * range, which no collection is large enough to tell apart.
 */
export function parseClampedInt64Token(token: Buffer): number {
  return clampInt64(parseInt64Token(token))
}

/**
 * The count of SRANDMEMBER, ZRANDMEMBER and HRANDFIELD
 * (`getRangeLongFromObjectOrReply(-LONG_MAX, LONG_MAX)`). Kept exact for
 * {@link clampRandomCount}, which the caller runs once its options are parsed.
 */
export function parseRandomCount(token: Buffer): bigint {
  const count = parseInt64Token(token)
  if (count === INT64_MIN) {
    throw errors.longMinOutOfRange()
  }

  return count
}

/**
 * A parsed random count as a number. `withPairs` is WITHSCORES / WITHVALUES:
 * real Redis replies two elements per pick, so twice the count must fit a long.
 */
export function clampRandomCount(count: bigint, withPairs: boolean): number {
  const limit = INT64_MAX / 2n
  if (withPairs && (count < -limit || count > limit)) {
    throw errors.valueOutOfRange()
  }

  return clampInt64(count)
}

/**
 * `count` distinct random positions in `0..size-1`, in ascending order.
 * Popped and sampled members are replied in storage order: that is the order
 * Redis replies a listpack's sample in (sets, and from 7.2 hashes and sorted
 * sets), and for any other encoding, whose sample it replies in random order,
 * it is one random order among others.
 */
export function randomPositions(
  size: number,
  count: number,
  random: RandomSource,
): number[] {
  const pool = Array.from({ length: size }, (_, i) => i)
  for (let i = 0; i < count; i++) {
    const j = i + random.index(size - i)
    ;[pool[i], pool[j]] = [pool[j], pool[i]]
  }
  return pool.slice(0, count).sort((a, b) => a - b)
}

/**
 * Up to `count` distinct random `values`, in the order they are given: all of
 * them when `count` covers them, as Redis then iterates the collection.
 */
export function randomSample<T>(
  values: T[],
  count: number,
  random: RandomSource,
): T[] {
  if (count >= values.length) return values
  return randomPositions(values.length, count, random).map(
    position => values[position],
  )
}

/**
 * One random element of the `size` that `values` walks, found without copying
 * them: a Map has no access by position, so the walk stops at the pick.
 */
export function randomElement<T>(
  values: Iterable<T>,
  size: number,
  random: RandomSource,
): T | undefined {
  let skip = random.index(size)
  for (const value of values) {
    if (skip-- === 0) return value
  }
  return undefined
}

export type ExpireUnit = 'EX' | 'PX' | 'EXAT' | 'PXAT'

/**
 * The EX / PX / EXAT / PXAT time of SET, SETEX, PSETEX and GETEX as an
 * absolute deadline in ms, checked as `getExpireMillisecondsOrReply`
 * (t_string.c) does (#592): any int64, but `invalid expire time` when it is
 * not positive, when seconds overflow on the way to ms, or when the deadline
 * passes LLONG_MAX.
 */
export function stringExpireDeadlineMs(
  token: Buffer,
  unit: ExpireUnit,
  commandName: string,
  profile: CompatibilityProfile,
  now: number,
): Int64 {
  const value = parseInt64Token(token)
  const seconds = unit === 'EX' || unit === 'EXAT'
  if (value <= 0n || (seconds && value > INT64_MAX / 1000n)) {
    throw errors.invalidExpireTime(commandName, profile)
  }

  let ms = seconds ? value * 1000n : value
  if (unit === 'EX' || unit === 'PX') ms += BigInt(now)
  if (ms > INT64_MAX) {
    throw errors.invalidExpireTime(commandName, profile)
  }
  return exactInt64(ms)
}

/**
 * The time of EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT as an absolute deadline
 * in ms, checked as `expireGenericCommand` (expire.c) does (#592): any int64,
 * negative included, but `invalid expire time` when seconds overflow on the
 * way to ms or adding `basetime` (now, or 0 for the *AT forms) would.
 */
export function keyExpireDeadlineMs(
  token: Buffer,
  seconds: boolean,
  basetime: number,
  commandName: string,
  profile: CompatibilityProfile,
): Int64 {
  let when = parseInt64Token(token)
  if (seconds) {
    if (when > INT64_MAX / 1000n || when < INT64_MIN / 1000n) {
      throw errors.invalidExpireTime(commandName, profile)
    }
    when *= 1000n
  }

  const base = BigInt(basetime)
  if (when > INT64_MAX - base) {
    throw errors.invalidExpireTime(commandName, profile)
  }
  return exactInt64(when + base)
}

export {
  expectSubcommandArgCount,
  subcommandArityError,
  subcommandSyntaxError,
  unknownSubcommandError,
} from '../core/subcommand-errors'

export function requireNextOptionValue(
  args: readonly Buffer[],
  index: number,
): Buffer {
  const value = args[index]
  if (!value) {
    throw errors.syntax()
  }

  return value
}

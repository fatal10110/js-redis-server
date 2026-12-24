import type { Int64 } from '../core/int64'
import type {
  HashEncoding,
  RedisHashData,
  RedisHashField,
  StoredView,
} from './data-types'

export type { HashEncoding }

// Real Redis keeps a small hash as a listpack (a ziplist on 6.2, a
// `listpackex` once a field has a TTL on Redis 7.4+) and a large one as a
// hashtable, and HSCAN depends on which one it is: a listpack is answered
// whole with cursor 0 whatever the COUNT, a hashtable is paged (#657).
//
// A hash's `encoding` records which one a real server would hold. The helpers
// below mirror the conversions in t_hash.c: a listpack becomes a hashtable
// when it grows past `hash-max-listpack-entries` or receives a field or value
// longer than `hash-max-listpack-value`, and never converts back.
//
// On Redis 7.4+ the commands that set field TTLs first turn a listpack into a
// `listpackex`, whether or not they go on to set one. It never turns back into
// a listpack, and it orders its fields by expiry, which every whole-hash read
// shows (#734).

/** The part of the server configuration that decides a hash's encoding. */
export type HashEncodingRules = {
  /** `hash-max-listpack-entries` (`hash-max-ziplist-entries` on 6.2). */
  readonly maxEntries: number
  /** `hash-max-listpack-value` (`hash-max-ziplist-value` on 6.2). */
  readonly maxValue: number
  /**
   * Redis 7.2 / Valkey 7.2: `hashTypeTryConversion()` also counts the pairs
   * it is given, so an HSET of more pairs than the entry limit converts up
   * front, duplicates included.
   */
  readonly sizeHint: boolean
  /**
   * Redis 7.0+: `hashTypeSet()` checks the field and value lengths itself,
   * which covers HINCRBY and HINCRBYFLOAT. 6.2's does not, so there they
   * leave a ziplist alone however long the field.
   */
  readonly lengthCheckOnWrite: boolean
  /** Valkey 9.0: a listpack holds no field TTL, so setting one converts. */
  readonly fieldTtlHashtable: boolean
}

export const DEFAULT_HASH_ENCODING_RULES: HashEncodingRules = {
  maxEntries: 512,
  maxValue: 64,
  sizeHint: true,
  lengthCheckOnWrite: true,
  fieldTtlHashtable: false,
}

/** The encoding a real server would hold `hash` in. */
export function hashEncoding(hash: StoredView<RedisHashData>): HashEncoding {
  return hash.encoding ?? 'listpack'
}

/**
 * `hashTypeTryConversion()`, which HSET, HMSET, HSETNX and Redis's HSETEX run
 * on the pairs they were given before writing any of them.
 */
export function prepareHashForAdd(
  hash: RedisHashData,
  pairs: readonly { field: Buffer; value: Buffer }[],
  rules: HashEncodingRules,
): void {
  if (
    (rules.sizeHint && pairs.length > rules.maxEntries) ||
    pairs.some(({ field, value }) => tooLong(field, value, rules))
  ) {
    hash.encoding = 'hashtable'
  }
}

/** `hashTypeSet()`: stores `entry`, converting a listpack that cannot hold it. */
export function writeHashField(
  hash: RedisHashData,
  entry: RedisHashField,
  rules: HashEncodingRules,
): void {
  hash.fields.set(entry.field.toString('hex'), entry)
  if (
    hash.fields.size > rules.maxEntries ||
    (rules.lengthCheckOnWrite && tooLong(entry.field, entry.value, rules))
  ) {
    hash.encoding = 'hashtable'
  }
}

/**
 * `hashTypeSetExInit()`: what HEXPIRE and its variants, HGETEX with an
 * expiration option and HSETEX with an expire time do to an existing hash
 * before they look at any field or condition. Valkey has no listpackex.
 */
export function prepareHashForFieldTtl(
  hash: RedisHashData,
  rules: HashEncodingRules,
): void {
  if (!rules.fieldTtlHashtable && hashEncoding(hash) === 'listpack') {
    hash.encoding = 'listpackex'
  }
}

/**
 * `listpackExAddInternal()`: moves `entry` to its place in a listpackex. A
 * field with a TTL goes before the first one that expires no sooner (so before
 * its equals) or never; one without goes last. Other encodings keep a field
 * where it is.
 */
export function placeHashField(
  hash: RedisHashData,
  entry: RedisHashField,
): void {
  if (hashEncoding(hash) !== 'listpackex') return

  const { fields } = hash
  const { expiresAt } = entry
  const id = entry.field.toString('hex')
  fields.delete(id)
  const others = Array.from(fields)
  const next =
    expiresAt === undefined
      ? -1
      : others.findIndex(
          ([, other]) =>
            other.expiresAt === undefined || other.expiresAt >= expiresAt,
        )
  fields.set(id, entry)
  if (next === -1) return
  // A Map only appends: move what follows the field behind it.
  for (const [otherId, other] of others.slice(next)) {
    fields.delete(otherId)
    fields.set(otherId, other)
  }
}

/**
 * HDEL and HGETDEL removing the field `id`: a listpackex is unregistered with
 * its last field TTL.
 */
export function deleteHashField(hash: RedisHashData, id: string): void {
  const expires = hash.fields.get(id)?.expiresAt !== undefined
  hash.fields.delete(id)
  if (expires && firstHashFieldExpiry(hash) === undefined) {
    delete hash.minExpire
  }
}

/** `listpackExGetMinExpire()`: a listpackex starts with its earliest TTL. */
export function firstHashFieldExpiry(
  hash: StoredView<RedisHashData>,
): Int64 | undefined {
  const [first] = hash.fields.values()
  return first?.expiresAt
}

/**
 * `hashTypeGetMinExpire(o, 0)`: the deadline registered for a listpackex. Once
 * it passes, active expiry registers the earliest one left in its place.
 */
export function hashMinExpire(
  hash: StoredView<RedisHashData>,
  now: number,
): Int64 | undefined {
  const { minExpire } = hash
  return minExpire !== undefined && minExpire <= now
    ? firstHashFieldExpiry(hash)
    : minExpire
}

/** `HASH_NEW_EXPIRE_DIFF_THRESHOLD`, in milliseconds. */
const MIN_EXPIRE_THRESHOLD = 4000n

/**
 * `hashTypeSetExDone()`: registers the earliest deadline of a listpackex after
 * a command that sets field TTLs, unless the command cannot have changed it or
 * changed it by less than 4 seconds.
 *
 * @param touched the earliest deadline the command replaced, removed or set.
 */
export function settleHashMinExpire(
  hash: RedisHashData,
  touched: Int64 | undefined,
  now: number,
): void {
  if (hashEncoding(hash) !== 'listpackex') return

  const previous = hashMinExpire(hash, now)
  if (previous !== undefined && (touched === undefined || previous < touched)) {
    return
  }
  const next = firstHashFieldExpiry(hash)
  if (previous !== undefined && next !== undefined) {
    const change = BigInt(next) - BigInt(previous)
    if (change > -MIN_EXPIRE_THRESHOLD && change < MIN_EXPIRE_THRESHOLD) return
  }
  hash.minExpire = next
}

function tooLong(
  field: Buffer,
  value: Buffer,
  rules: HashEncodingRules,
): boolean {
  return field.length > rules.maxValue || value.length > rules.maxValue
}

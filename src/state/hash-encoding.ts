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

function tooLong(
  field: Buffer,
  value: Buffer,
  rules: HashEncodingRules,
): boolean {
  return field.length > rules.maxValue || value.length > rules.maxValue
}

import { allocated } from './allocation'
import type { RedisStringData, StoredView } from './data-types'
import { intsetValue } from './set-encoding'

// Real Redis stores a string value SET gives it as an integer when it is one,
// inside the object when it is short (`embstr`), and as a separate string
// otherwise (`raw`). OBJECT ENCODING tells them apart (#117), and so OBJECT
// REFCOUNT, since small integers are shared objects. The value alone decides,
// except where a command stored it another way: APPEND, SETRANGE, SETBIT and
// the like work on a raw string however short, and INCRBYFLOAT stores its
// result as text. `RedisStringData.encoding` records those.

export type StringEncoding = 'int' | 'embstr' | 'raw'

/** `OBJ_ENCODING_EMBSTR_SIZE_LIMIT`: the longest `embstr`. */
const EMBSTR_SIZE_LIMIT = 44
/** `OBJ_SHARED_INTEGERS`: 0 up to this (excluded) are shared objects. */
const SHARED_INTEGERS = 10_000n

/** The encoding a real server would hold `string` in. */
export function stringEncoding(
  string: StoredView<RedisStringData>,
): StringEncoding {
  const { value, encoding } = string
  if (encoding === 'raw' || value.length > EMBSTR_SIZE_LIMIT) return 'raw'
  if (encoding === 'embstr' || intsetValue(value) === null) return 'embstr'
  return 'int'
}

/**
 * Whether the value is one of the integer objects every key shares; COPY
 * makes one of its own.
 */
export function isSharedInteger(string: StoredView<RedisStringData>): boolean {
  if (string.unshared || stringEncoding(string) !== 'int') return false
  const value = intsetValue(string.value)
  return value !== null && value >= 0n && value < SHARED_INTEGERS
}

/**
 * Valkey 8.1+ stores the key and its expire time in the value's object, and
 * embeds a string only when all of it takes up to 64 bytes
 * (`createStringObjectWithKeyAndExpire()`, valkey@9.0.0 object.c:234).
 */
export function embedsWithKey(
  key: Buffer,
  value: Buffer,
  expires: boolean,
): boolean {
  const object = 16 + (expires ? 8 : 0)
  // An sds string: its header, the bytes and a NUL. The key is preceded by
  // the size of its header.
  const keyHeader = key.length < 32 ? 1 : 3
  const embeddedKey = 1 + keyHeader + key.length + 1
  const embeddedValue = 3 + value.length + 1
  return object + embeddedKey + embeddedValue <= 64
}

/**
 * Whether the object Valkey 8.1+ stores a string in has room for an expire
 * time the key does not have: a long key's always does, a shorter one's if the
 * allocation has 8 bytes to spare (`createObjectWithKeyAndExpire()`,
 * valkey@9.0.0 object.c:55). An embedded string's never does: it takes up to
 * 64 bytes, and the size classes up to there are 8 bytes apart.
 */
export function hasExpireRoom(key: Buffer): boolean {
  if (key.length >= 128) return true
  const size = 16 + 1 + (key.length < 32 ? 1 : 3) + key.length + 1
  return allocated(size) >= size + 8
}

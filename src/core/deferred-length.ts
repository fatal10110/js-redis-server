import type { RedisValue } from './redis-value'
import { encodeRedisValue, type RespEncodeOptions } from './resp-encoder'

/** Kept beside the values: no reader of a reply has a use for it. */
const deferred = new WeakSet<RedisValue>()

/**
 * Mark an array, set or map whose length the server writes only once its
 * elements are out (`addReplyDeferredLen`), or a bulk string it fills in
 * later. The reply is the same; {@link deferredBytes} tells how much of it
 * Valkey 8.0 leaves out of CLUSTER SLOT-STATS.
 */
export function deferredLength(value: RedisValue): RedisValue {
  deferred.add(value)
  return value
}

/**
 * The bytes of `value`, at any depth, that the server fills in later: the
 * header of a marked aggregate, the whole of a marked bulk string.
 */
export function deferredBytes(
  value: RedisValue,
  options: RespEncodeOptions,
): number {
  let bytes = 0
  if (deferred.has(value)) {
    const encoded = encodeRedisValue(value, options)
    bytes =
      value.kind === 'bulk-string' ? encoded.length : encoded.indexOf('\n') + 1
  }
  for (const child of childrenOf(value)) {
    bytes += deferredBytes(child, options)
  }
  return bytes
}

function childrenOf(value: RedisValue): readonly RedisValue[] {
  switch (value.kind) {
    case 'array':
      // Random picks are leaves, and drawn when read.
      return value.picks ? [] : value.items
    case 'set':
    case 'push':
      return value.items
    case 'map':
    case 'map-pairs':
      return value.entries.flat()
    default:
      return []
  }
}

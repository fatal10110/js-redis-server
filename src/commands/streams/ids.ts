import { RedisCommandError, errors } from '../../core/redis-error'
import type { StreamId } from '../../state/data-types'
import { compareStreamId, MIN_ID } from '../../state/stream-ids'
import { parseInt64Token } from '../helpers'

// StreamId arithmetic now lives in the state layer; re-export it here so the
// streams command modules keep importing it from a single place.
export {
  MIN_ID,
  formatStreamId,
  streamIdKey,
  compareStreamId,
  cloneStreamId,
  maxStreamId,
} from '../../state/stream-ids'

export const MAX_UINT64 = (1n << 64n) - 1n
export const MAX_ID: StreamId = { ms: MAX_UINT64, seq: MAX_UINT64 }

export function bufferId(value: Buffer): string {
  return value.toString('hex')
}

const MIN_INT64_MAGNITUDE = 1n << 63n

/**
 * One number of a stream id, read the way real Redis' `string2ull` does: a
 * plain int64 first (where a negative one is refused), then whatever
 * `strtoull` takes, so leading blanks, a `+` sign and leading zeros pass, and
 * a negative number spelled so that only `strtoull` reads it (`-0`, `-01`)
 * wraps around.
 */
export function parseUint64(token: string): bigint | null {
  const match = /^[ \t\n\v\f\r]*([+-]?)(\d+)$/.exec(token)
  if (!match) return null

  const magnitude = BigInt(match[2])
  if (magnitude > MAX_UINT64) return null
  if (match[1] !== '-') return magnitude

  if (/^-[1-9]/.test(token) && magnitude <= MIN_INT64_MAGNITUDE) return null
  return BigInt.asUintN(64, -magnitude)
}

// The longest id real Redis copies into its parse buffer.
export const MAX_ID_LENGTH = 127

function parseIdParts(token: string): { ms: bigint; seq: bigint | null } {
  if (token.length > MAX_ID_LENGTH) throw errors.invalidStreamId()

  const dash = token.indexOf('-')
  const ms = parseUint64(dash === -1 ? token : token.slice(0, dash))
  if (ms === null) throw errors.invalidStreamId()
  if (dash === -1) return { ms, seq: null }

  const seq = parseUint64(token.slice(dash + 1))
  if (seq === null) throw errors.invalidStreamId()
  return { ms, seq }
}

// XDEL ids are exact: "<ms>-<seq>", or "<ms>" meaning "<ms>-0".
export function parseExactId(token: string): StreamId {
  const { ms, seq } = parseIdParts(token)
  return { ms, seq: seq ?? 0n }
}

/**
 * A bound of an id interval (XRANGE, XREVRANGE, XPENDING, XAUTOCLAIM) as the
 * inclusive id it stands for. `-` / `+` are the open ends, and a bare ms gets
 * the lowest (start) or highest (end) seq. After a leading `(` the bound is
 * exclusive, so it moves one id inwards; `-` and `+` are no ids there.
 */
export function parseRangeId(token: string, isStart: boolean): StreamId {
  if (token === '-') return MIN_ID
  if (token === '+') return MAX_ID

  const exclusive = token.length > 1 && token.startsWith('(')
  const { ms, seq } = parseIdParts(exclusive ? token.slice(1) : token)
  const id = { ms, seq: seq ?? (isStart ? 0n : MAX_UINT64) }
  if (!exclusive) return id

  const moved = isStart ? incrementStreamId(id) : decrementStreamId(id)
  if (!moved) {
    throw new RedisCommandError(
      `invalid ${isStart ? 'start' : 'end'} ID for the interval`,
    )
  }
  return moved
}

/** Whether `id` lies between two inclusive bounds. */
export function isIdInRange(
  id: StreamId,
  start: StreamId,
  end: StreamId,
): boolean {
  return compareStreamId(id, start) >= 0 && compareStreamId(id, end) <= 0
}

/** An int64 argument whose command answers `ERR <message>` for a bad token. */
export function parseLongLong(token: Buffer, message: string): bigint {
  return parseInt64Token(token, () => new RedisCommandError(message))
}

// Redis' streamIncrID: the next id, or null past the maximum.
export function incrementStreamId(id: StreamId): StreamId | null {
  if (id.seq < MAX_UINT64) return { ms: id.ms, seq: id.seq + 1n }
  if (id.ms < MAX_UINT64) return { ms: id.ms + 1n, seq: 0n }
  return null
}

// Redis' streamDecrID: the previous id, or null before 0-0.
function decrementStreamId(id: StreamId): StreamId | null {
  if (id.seq > 0n) return { ms: id.ms, seq: id.seq - 1n }
  if (id.ms > 0n) return { ms: id.ms - 1n, seq: MAX_UINT64 }
  return null
}

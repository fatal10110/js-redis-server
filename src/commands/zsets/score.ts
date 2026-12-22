import type { CompatibilityProfile } from '../../core/compatibility/profile'
import { parseScoreRangeToken } from '../../core/double-token'
import { errors } from '../../core/redis-error'
import type {
  RedisSortedSetData,
  RedisSortedSetMember,
  StoredView,
} from '../../state/data-types'
import { firstIndexWhere } from '../../state/sorted-search'
import { getSortedMembers } from './helpers'

export type ScoreBound = { value: number; exclusive: boolean }

/**
 * A ZRANGEBYSCORE / ZCOUNT / ZRANGE BYSCORE / ZREMRANGEBYSCORE bound, read
 * like `zslParseRange()`: an optional `(`, then the converter of the profile
 * (an empty rest is 0, `1e400` is infinity).
 */
export function parseScoreBoundArg(
  token: Buffer | string,
  profile: CompatibilityProfile,
): ScoreBound {
  const bytes = typeof token === 'string' ? Buffer.from(token) : token
  const exclusive = bytes[0] === 0x28 // '('
  const value = parseScoreRangeToken(
    exclusive ? bytes.subarray(1) : bytes,
    profile,
  )
  if (value === undefined) throw errors.minMaxNotFloat()
  return { value, exclusive }
}

export function scoreWithinBounds(
  score: number,
  min: ScoreBound,
  max: ScoreBound,
) {
  return !isBelow(score, min) && !isAbove(score, max)
}

function isBelow(score: number, min: ScoreBound): boolean {
  return min.exclusive ? score <= min.value : score < min.value
}

function isAbove(score: number, max: ScoreBound): boolean {
  return max.exclusive ? score >= max.value : score > max.value
}

/** The members with a score within the bounds, in rank order. */
export function membersInScoreRange(
  zset: StoredView<RedisSortedSetData>,
  min: ScoreBound,
  max: ScoreBound,
): RedisSortedSetMember[] {
  const sorted = getSortedMembers(zset)
  const start = firstIndexWhere(sorted, entry => !isBelow(entry.score, min))
  const end = firstIndexWhere(sorted, entry => isAbove(entry.score, max))
  return sorted.slice(start, Math.max(start, end))
}

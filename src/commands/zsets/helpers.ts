import type { CompatibilityProfile } from '../../core/compatibility/profile'
import { parseString2dToken } from '../../core/double-token'
import { errors } from '../../core/redis-error'
import type {
  RedisSortedSetData,
  RedisSortedSetMember,
  StoredView,
} from '../../state/data-types'
import type { ZsetEncodingRules } from '../../state/zset-encoding'
import { getSortedMembers } from '../../state/zset-order'
import { configuredZsetListpackLimits } from '../config'

export { getSortedMembers }

/** The first `count` members a pop from this end takes, in that order. */
export function membersToPop(
  zset: StoredView<RedisSortedSetData>,
  side: 'min' | 'max',
  count: number,
): RedisSortedSetMember[] {
  const sorted = getSortedMembers(zset)
  if (side === 'min') return sorted.slice(0, count)
  return sorted.slice(Math.max(0, sorted.length - count)).reverse()
}

/** A ZADD / ZINCRBY score, read like Redis' `string2d()`. */
export function parseFloatArg(
  token: Buffer | string,
  profile: CompatibilityProfile,
): number {
  const value = parseString2dToken(token, profile)
  if (value === undefined) throw errors.expectedFloat()
  return value
}

export function assertValidResultingScore(score: number) {
  if (Number.isNaN(score)) {
    throw errors.resultingScoreNaN()
  }
}

type ZsetEncodingServer = { readonly profile: CompatibilityProfile }

/** The server settings that decide a sorted set's encoding (#512). */
export function zsetEncodingRules(
  server: ZsetEncodingServer,
): ZsetEncodingRules {
  const { maxEntries, maxValue } = configuredZsetListpackLimits(server)
  return {
    maxEntries,
    maxValue,
    sizeHint: server.profile.has('zset.add-size-hint'),
    longestMemberHint: server.profile.has('zset.add-longest-member-hint'),
    integerScores: server.profile.has('zset.listpack-integer-scores'),
    unknownStoreLengthSkiplist:
      server.profile.has('zset.rangestore-unknown-length-skiplist') &&
      !server.profile.has('zset.rangestore-unknown-length-listpack'),
  }
}

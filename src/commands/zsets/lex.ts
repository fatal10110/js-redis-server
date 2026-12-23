import { asciiUpperCase } from '../../core/ascii-case'
import { t } from '../../core/command-schema'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import { parseClampedInt64Token } from '../helpers'
import type {
  RedisSortedSetData,
  RedisSortedSetMember,
  StoredView,
} from '../../state/data-types'
import { zsetEncoding } from '../../state/zset-encoding'
import { getSortedMembers } from '../../state/zset-order'

// Lexicographic range bounds — used by ZRANGEBYLEX/ZREVRANGEBYLEX/ZLEXCOUNT/
// ZREMRANGEBYLEX and ZRANGE/ZRANGESTORE BYLEX. Members compare as raw bytes
// (not localeCompare — see #41).
export type LexBound =
  | { kind: 'min' } // `-` negative infinity
  | { kind: 'max' } // `+` positive infinity
  | { kind: 'value'; value: Buffer; exclusive: boolean }

export function parseLexBoundArg(token: Buffer): LexBound {
  if (token.length === 1) {
    if (token[0] === 0x2d /* - */) return { kind: 'min' }
    if (token[0] === 0x2b /* + */) return { kind: 'max' }
  }

  const prefix = token[0]
  if (prefix === 0x5b /* [ */) {
    return { kind: 'value', value: token.subarray(1), exclusive: false }
  }
  if (prefix === 0x28 /* ( */) {
    return { kind: 'value', value: token.subarray(1), exclusive: true }
  }

  throw errors.invalidLexRange()
}

function reachesMin(member: Buffer, min: LexBound): boolean {
  if (min.kind !== 'value') return min.kind === 'min'
  const cmp = Buffer.compare(member, min.value)
  return min.exclusive ? cmp > 0 : cmp >= 0
}

function withinMax(member: Buffer, max: LexBound): boolean {
  if (max.kind !== 'value') return max.kind === 'max'
  const cmp = Buffer.compare(member, max.value)
  return max.exclusive ? cmp < 0 : cmp <= 0
}

/**
 * A LIMIT, for BYSCORE and rank ranges too: both are any int64 (#576). A
 * negative offset is an empty range and a negative count the rest of it.
 */
export type LexLimit = { offset: number; count: number }

export type LexRangeArgs = {
  key: Buffer
  first: Buffer
  second: Buffer
  limit?: LexLimit
}

// ZRANGEBYLEX key min max [LIMIT offset count]
// ZREVRANGEBYLEX key max min [LIMIT offset count] — caller maps first/second.
export function createLexRangeSchema() {
  return t.custom<LexRangeArgs>({ min: 3, keys: [0] }, (input, index, ctx) => {
    const key = input[index]
    const first = input[index + 1]
    const second = input[index + 2]
    if (!key || !first || !second) {
      throw new WrongNumberOfArgumentsError(ctx.commandName)
    }

    let cursor = index + 3
    let limit: LexLimit | undefined
    let withScores = false
    // LIMIT may repeat, and the last one wins. WITHSCORES is a known option
    // here, refused only once every option is read.
    while (cursor < input.length) {
      const option = asciiUpperCase(input[cursor]!.toString())
      if (option === 'WITHSCORES') {
        withScores = true
        cursor++
        continue
      }
      if (option !== 'LIMIT') throw errors.syntax()
      const offsetTok = input[cursor + 1]
      const countTok = input[cursor + 2]
      if (!offsetTok || !countTok) throw errors.syntax()
      limit = {
        offset: parseClampedInt64Token(offsetTok),
        count: parseClampedInt64Token(countTok),
      }
      cursor += 3
    }
    if (withScores) throw errors.zrangeWithScoresByLex()

    return { value: { key, first, second, limit }, nextIndex: cursor }
  })
}

export function applyLexLimit(
  members: RedisSortedSetMember[],
  limit: LexLimit | undefined,
): RedisSortedSetMember[] {
  if (!limit) return members
  if (limit.offset < 0) return []
  const end = limit.count < 0 ? members.length : limit.offset + limit.count
  return members.slice(limit.offset, end)
}

/**
 * The members a lex range command answers, in reply order.
 *
 * Every member normally has the same score, so rank order is lex order. With
 * different scores a real listpack still searches as if it were (#790): it
 * finds the first member, from the end the range starts at, within the near
 * bound, and walks on until one is past the far bound (redis@7.2.4
 * t_zset.c:931-1005, 3483-3545). LIMIT's offset skips members of that walk
 * without testing them, one past the far bound included.
 *
 * A skiplist searches through randomly chosen levels, so its reply for
 * different scores changes from run to run: there is none to match, and each
 * member is tested against both bounds.
 */
export function membersInLexRange(
  zset: StoredView<RedisSortedSetData>,
  min: LexBound,
  max: LexBound,
  options: { rev?: boolean; limit?: LexLimit } = {},
): RedisSortedSetMember[] {
  const { rev = false, limit } = options
  const ranked = getSortedMembers(zset).slice()
  const first = ranked[0]
  const last = ranked[ranked.length - 1]
  if (rev) ranked.reverse()

  if (zsetEncoding(zset) === 'skiplist') {
    const matched = ranked.filter(
      ({ member }) => reachesMin(member, min) && withinMax(member, max),
    )
    return applyLexLimit(matched, limit)
  }

  // zzlIsInLexRange(): decided by the two ends alone.
  if (!first || !last) return []
  if (!reachesMin(last.member, min) || !withinMax(first.member, max)) return []

  const inNearBound = (entry: RedisSortedSetMember) =>
    rev ? withinMax(entry.member, max) : reachesMin(entry.member, min)
  const pastFarBound = (entry: RedisSortedSetMember) =>
    rev ? !reachesMin(entry.member, min) : !withinMax(entry.member, max)

  const start = ranked.findIndex(inNearBound)
  if (start === -1 || pastFarBound(ranked[start]!)) return []

  const candidates = applyLexLimit(ranked.slice(start), limit)
  const end = candidates.findIndex(pastFarBound)
  return end === -1 ? candidates : candidates.slice(0, end)
}

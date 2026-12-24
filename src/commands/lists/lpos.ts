import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import { INT64_MAX, clampInt64 } from '../../core/int64'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import { RedisValue } from '../../core/redis-value'
import type { CompatibilityProfile } from '../../core/compatibility/profile'
import {
  INT64_MIN,
  array,
  deferredArray,
  bulk,
  integer,
  parseClampedInt64Token,
  parseInt64InRange,
  parseInt64Token,
} from '../helpers'

/**
 * RANK -9223372036854775808 is out of range from 7.2 (`lpos.rank-range-check`);
 * before that LPOS negates it into itself, still negative, and the first match
 * from the tail wins: RANK -1.
 */
function parseLposRank(token: Buffer, profile: CompatibilityProfile): number {
  if (parseInt64Token(token) === INT64_MIN) {
    if (profile.has('lpos.rank-range-check')) {
      throw errors.longMinOutOfRange()
    }
    return -1
  }
  return parseClampedInt64Token(token)
}

/** COUNT or MAXLEN: one message for a negative and for no integer at all. */
function parseLposLimit(token: Buffer, createError: () => Error): number {
  return clampInt64(parseInt64InRange(token, 0n, INT64_MAX, createError))
}

type LposArgs = {
  key: Buffer
  element: Buffer
  rank: number
  count?: number
  maxlen: number
}

export const lposCommand = defineCommand({
  name: 'lpos',
  schema: t.custom<LposArgs>({ min: 2, keys: [0] }, (input, index, ctx) => {
    const key = input[index]
    const element = input[index + 1]
    if (!key || !element) {
      throw new WrongNumberOfArgumentsError(ctx.commandName)
    }

    let rank = 1
    let count: number | undefined
    let maxlen = 0
    let cursor = index + 2

    while (cursor < input.length) {
      const option = asciiUpperCase(input[cursor].toString())
      const valueToken = input[cursor + 1]
      if (!valueToken) {
        throw errors.syntax()
      }

      if (option === 'RANK') {
        rank = parseLposRank(valueToken, ctx.profile)
        if (rank === 0) throw errors.lposRankZero(ctx.profile)
      } else if (option === 'COUNT') {
        count = parseLposLimit(valueToken, errors.lposCountNegative)
      } else if (option === 'MAXLEN') {
        maxlen = parseLposLimit(valueToken, errors.lposMaxlenNegative)
      } else {
        throw errors.syntax()
      }

      cursor += 2
    }

    return { value: { key, element, rank, count, maxlen }, nextIndex: cursor }
  }),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const hasCount = args.count !== undefined
    const list = ctx.db.readList(args.key)
    if (!list || list.values.length === 0) {
      return hasCount ? array([]) : bulk(null)
    }

    const target = args.element.toString('binary')
    const forward = args.rank > 0
    const step = forward ? 1 : -1
    const len = list.values.length
    // count===0 means "return all matches"; absent means "return first only"
    const limit = hasCount ? (args.count === 0 ? Infinity : args.count!) : 1

    const results: number[] = []
    let toSkip = Math.abs(args.rank) - 1
    let comparisons = 0

    for (let i = forward ? 0 : len - 1; i >= 0 && i < len; i += step) {
      if (args.maxlen !== 0 && comparisons >= args.maxlen) break
      comparisons++
      if (list.values[i].toString('binary') !== target) continue

      if (toSkip > 0) {
        toSkip--
        continue
      }
      results.push(i)
      if (results.length >= limit) break
    }

    if (!hasCount) {
      return results.length === 0 ? bulk(null) : integer(results[0])
    }
    return deferredArray(results.map(idx => RedisValue.integer(idx)))
  },
})

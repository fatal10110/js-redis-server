import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import type { RedisExecutionContext } from '../../core/redis-context'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import { RedisValue } from '../../core/redis-value'
import { RedisResult } from '../../core/redis-result'
import type { RedisSortedSetMember } from '../../state/data-types'
import { deferredLength } from '../../core/deferred-length'
import {
  array,
  deferredArray,
  integer,
  parseClampedInt64Token,
  scorePairs,
} from '../helpers'
import { getSortedMembers } from './helpers'
import {
  membersInScoreRange,
  parseScoreBoundArg,
  scoreWithinBounds,
  type ScoreBound,
} from './score'

// ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]
// ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset count]
// WITHSCORES and LIMIT may appear in either order, matching real Redis.
type ScoreLimit = { offset: number; count: number }

type ScoreRangeArgs = {
  key: Buffer
  first: Buffer
  second: Buffer
  withScores: boolean
  limit?: ScoreLimit
}

function createScoreRangeSchema() {
  const layout = { min: 3, keys: [0] }
  return t.custom<ScoreRangeArgs>(layout, (input, index, ctx) => {
    const key = input[index]
    const first = input[index + 1]
    const second = input[index + 2]
    if (!key || !first || !second) {
      throw new WrongNumberOfArgumentsError(ctx.commandName)
    }

    let withScores = false
    let limit: ScoreLimit | undefined

    let cursor = index + 3
    while (cursor < input.length) {
      const option = asciiUpperCase(input[cursor]!.toString())

      if (option === 'WITHSCORES') {
        withScores = true
        cursor++
        continue
      }

      if (option === 'LIMIT') {
        const offsetTok = input[cursor + 1]
        const countTok = input[cursor + 2]
        if (!offsetTok || !countTok) throw errors.syntax()
        limit = {
          offset: parseClampedInt64Token(offsetTok),
          count: parseClampedInt64Token(countTok),
        }
        cursor += 3
        continue
      }

      throw errors.syntax()
    }

    return {
      value: { key, first, second, withScores, limit },
      nextIndex: input.length,
    }
  })
}

function applyScoreLimit(
  members: RedisSortedSetMember[],
  limit: ScoreLimit | undefined,
): RedisSortedSetMember[] {
  if (!limit) return members
  if (limit.offset < 0) return []
  const end = limit.count < 0 ? members.length : limit.offset + limit.count
  return members.slice(limit.offset, end)
}

function buildScoreRangeResult(
  members: RedisSortedSetMember[],
  withScores: boolean,
): RedisResult {
  if (withScores) {
    return RedisResult.create(deferredLength(scorePairs(members)))
  }
  return deferredArray(
    members.map(entry => RedisValue.bulkString(entry.member)),
  )
}

/** Both bounds, which are parsed before the key is looked up. */
function scoreBounds(
  min: Buffer | string,
  max: Buffer | string,
  { server: { profile } }: RedisExecutionContext,
): { min: ScoreBound; max: ScoreBound } {
  return {
    min: parseScoreBoundArg(min, profile),
    max: parseScoreBoundArg(max, profile),
  }
}

export const zrangebyscoreCommand = defineCommand({
  name: 'zrangebyscore',
  schema: createScoreRangeSchema(),
  flags: ['readonly'],
  keys: args => [args.key],
  checkBeforeLookup: (args, ctx) => scoreBounds(args.first, args.second, ctx),
  execute: (args, ctx) => {
    const { min, max } = scoreBounds(args.first, args.second, ctx)
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return array([])
    const matched = membersInScoreRange(zset, min, max)
    return buildScoreRangeResult(
      applyScoreLimit(matched, args.limit),
      args.withScores,
    )
  },
})

export const zrevrangebyscoreCommand = defineCommand({
  name: 'zrevrangebyscore',
  schema: createScoreRangeSchema(),
  flags: ['readonly'],
  keys: args => [args.key],
  // ZREVRANGEBYSCORE takes bounds as `max min`.
  checkBeforeLookup: (args, ctx) => scoreBounds(args.second, args.first, ctx),
  execute: (args, ctx) => {
    const { min, max } = scoreBounds(args.second, args.first, ctx)
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return array([])
    const matched = membersInScoreRange(zset, min, max).reverse()
    return buildScoreRangeResult(
      applyScoreLimit(matched, args.limit),
      args.withScores,
    )
  },
})

export const zremrangebyscoreCommand = defineCommand({
  name: 'zremrangebyscore',
  schema: t.object({ key: t.key(), min: t.string(), max: t.string() }),
  flags: ['write'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const min = parseScoreBoundArg(args.min, ctx.server.profile)
    const max = parseScoreBoundArg(args.max, ctx.server.profile)
    let removed = 0
    ctx.db.updateSortedSet(args.key, zset => {
      for (const [hex, entry] of zset.entries()) {
        if (scoreWithinBounds(entry.score, min, max)) {
          zset.deleteMemberId(hex)
          removed++
        }
      }
    })
    return integer(removed)
  },
})

export const zremrangebyrankCommand = defineCommand({
  name: 'zremrangebyrank',
  schema: t.object({
    key: t.key(),
    start: t.clampedInteger(),
    stop: t.clampedInteger(),
  }),
  flags: ['write'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return integer(0)
    const sorted = getSortedMembers(zset)
    const len = sorted.length
    const start = args.start < 0 ? Math.max(0, len + args.start) : args.start
    const stop = args.stop < 0 ? len + args.stop : Math.min(args.stop, len - 1)
    if (start > stop) return integer(0)

    const toRemove = new Set(
      sorted.slice(start, stop + 1).map(m => m.member.toString('hex')),
    )
    let removed = 0
    ctx.db.updateSortedSet(args.key, set => {
      for (const hex of toRemove) {
        if (set.deleteMemberId(hex)) removed++
      }
    })
    return integer(removed)
  },
})

export const zcountCommand = defineCommand({
  name: 'zcount',
  schema: t.object({ key: t.key(), min: t.string(), max: t.string() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  checkBeforeLookup: (args, ctx) => scoreBounds(args.min, args.max, ctx),
  execute: (args, ctx) => {
    const { min, max } = scoreBounds(args.min, args.max, ctx)
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return integer(0)
    let count = 0
    for (const entry of zset.members.values()) {
      if (scoreWithinBounds(entry.score, min, max)) count++
    }
    return integer(count)
  },
})

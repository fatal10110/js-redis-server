import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import type { RedisExecutionContext } from '../../core/redis-context'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import { deferredLength } from '../../core/deferred-length'
import { RedisValue } from '../../core/redis-value'
import type {
  RedisSortedSetData,
  RedisSortedSetMember,
  StoredView,
} from '../../state/data-types'
import { RedisResult } from '../../core/redis-result'
import { array, integer, parseClampedInt64Token, scorePairs } from '../helpers'
import {
  applyLexLimit,
  type LexLimit,
  membersInLexRange,
  parseLexBoundArg,
} from './lex'
import { storedZsetByInsertion } from '../../state/zset-encoding'
import { replicaValueOf } from '../../state/replica-replay'
import { getSortedMembers, storeZset } from './helpers'
import { membersInScoreRange, parseScoreBoundArg } from './score'

// Modern ZRANGE (Redis 6.2+):
//   ZRANGE key min max [BYSCORE | BYLEX] [REV] [LIMIT offset count] [WITHSCORES]
// The legacy index-based form is the default (no BYSCORE/BYLEX). BYSCORE/BYLEX
// share the score-range and lex-range parsing/filtering helpers used by
// ZRANGEBYSCORE/ZRANGEBYLEX. With REV, the min/max arguments are given in
// reverse order (max then min), matching ZREVRANGEBYSCORE/ZREVRANGEBYLEX.
type ZrangeBy = 'index' | 'score' | 'lex'

type ZrangeSelectionArgs = {
  key: Buffer
  min: Buffer
  max: Buffer
  by: ZrangeBy
  rev: boolean
  limit?: LexLimit
}

type ZrangeArgs = ZrangeSelectionArgs & {
  withScores: boolean
}

type ZrangestoreArgs = ZrangeSelectionArgs & {
  destination: Buffer
}

type ParsedZrangeOptions = {
  by: ZrangeBy
  rev: boolean
  limit?: LexLimit
  withScores: boolean
}

function parseZrangeOptions(
  input: readonly Buffer[],
  cursor: number,
  options: { allowWithScores: boolean; by?: ZrangeBy; rev?: boolean },
): ParsedZrangeOptions {
  // A range type or direction the command itself sets counts as already given.
  let { by, rev } = options
  let withScores = false
  let limit: LexLimit | undefined

  // BYSCORE, BYLEX and REV are refused when given again; WITHSCORES and LIMIT
  // may repeat, and the last LIMIT wins.
  while (cursor < input.length) {
    const option = asciiUpperCase(input[cursor]!.toString())

    if (option === 'BYSCORE') {
      if (by) throw errors.syntax()
      by = 'score'
      cursor++
      continue
    }

    if (option === 'BYLEX') {
      if (by) throw errors.syntax()
      by = 'lex'
      cursor++
      continue
    }

    if (option === 'REV') {
      if (rev) throw errors.syntax()
      rev = true
      cursor++
      continue
    }

    if (option === 'WITHSCORES') {
      if (!options.allowWithScores) throw errors.syntax()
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

  by ??= 'index'
  // -1 is also the count real Redis starts from when no LIMIT is given: with it
  // a range by rank takes the LIMIT and ignores it, offset included.
  if (limit && limit.count !== -1 && by === 'index') {
    throw errors.zrangeLimitWithoutBy()
  }
  if (withScores && by === 'lex') throw errors.zrangeWithScoresByLex()

  return { by, rev: rev ?? false, limit, withScores }
}

function createZrangeSchema(fixed: { by?: ZrangeBy; rev?: boolean } = {}) {
  return t.custom<ZrangeArgs>({ min: 3, keys: [0] }, (input, index, ctx) => {
    const key = input[index]
    const min = input[index + 1]
    const max = input[index + 2]
    if (!key || !min || !max) {
      throw new WrongNumberOfArgumentsError(ctx.commandName)
    }

    return {
      value: {
        key,
        min,
        max,
        ...parseZrangeOptions(input, index + 3, {
          allowWithScores: true,
          ...fixed,
        }),
      },
      nextIndex: input.length,
    }
  })
}

function createZrangestoreSchema() {
  const layout = { min: 4, keys: [0, 1] }
  return t.custom<ZrangestoreArgs>(layout, (input, index, ctx) => {
    const destination = input[index]
    const key = input[index + 1]
    const min = input[index + 2]
    const max = input[index + 3]
    if (!destination || !key || !min || !max) {
      throw new WrongNumberOfArgumentsError(ctx.commandName)
    }

    const { by, rev, limit } = parseZrangeOptions(input, index + 4, {
      allowWithScores: false,
    })

    return {
      value: { destination, key, min, max, by, rev, limit },
      nextIndex: input.length,
    }
  })
}

/**
 * The selection of a range whose bounds are parsed: what is left to do once
 * the key is looked up.
 */
function parseZrangeSelection(
  args: ZrangeSelectionArgs,
  { server: { profile } }: RedisExecutionContext,
): (zset: StoredView<RedisSortedSetData>) => RedisSortedSetMember[] {
  // With REV the bounds are supplied as `max min`, so swap before parsing.
  const minTok = args.rev ? args.max : args.min
  const maxTok = args.rev ? args.min : args.max

  if (args.by === 'index') {
    const startIdx = parseClampedInt64Token(args.min)
    const stopIdx = parseClampedInt64Token(args.max)
    return zset =>
      sliceByIndex(getSortedMembers(zset), startIdx, stopIdx, args.rev)
  }

  if (args.by === 'score') {
    const min = parseScoreBoundArg(minTok, profile)
    const max = parseScoreBoundArg(maxTok, profile)
    return zset => {
      const matched = membersInScoreRange(zset, min, max)
      if (args.rev) matched.reverse()
      return applyLexLimit(matched, args.limit)
    }
  }

  // BYLEX
  const min = parseLexBoundArg(minTok)
  const max = parseLexBoundArg(maxTok)
  return zset => membersInLexRange(zset, min, max, args)
}

function buildStoredMembers(
  members: RedisSortedSetMember[],
): Map<string, RedisSortedSetMember> {
  return new Map(
    members.map(entry => [
      entry.member.toString('hex'),
      { member: Buffer.from(entry.member), score: entry.score },
    ]),
  )
}

function rangeReply(
  args: ZrangeSelectionArgs & { withScores: boolean },
  ctx: RedisExecutionContext,
): RedisResult {
  const select = parseZrangeSelection(args, ctx)
  const zset = ctx.db.readSortedSet(args.key)
  if (!zset) return array([])
  const members = select(zset)
  const reply = args.withScores
    ? scorePairs(members)
    : RedisValue.array(
        members.map(entry => RedisValue.bulkString(entry.member)),
      )
  // Only a range by rank, unless empty, has its length from the start.
  return RedisResult.create(
    args.by === 'index' && members.length > 0 ? reply : deferredLength(reply),
  )
}

function sliceByIndex(
  sorted: readonly RedisSortedSetMember[],
  startIdx: number,
  stopIdx: number,
  rev: boolean,
): RedisSortedSetMember[] {
  const len = sorted.length
  const start = startIdx < 0 ? Math.max(0, len + startIdx) : startIdx
  const stop = stopIdx < 0 ? len + stopIdx : Math.min(stopIdx, len - 1)
  if (start > stop) return []
  // With REV the indexes count from the highest rank.
  if (rev) return sorted.slice(len - 1 - stop, len - start).reverse()
  return sorted.slice(start, stop + 1)
}

export const zrangeCommand = defineCommand({
  name: 'zrange',
  schema: createZrangeSchema(),
  flags: ['readonly'],
  keys: args => [args.key],
  checkBeforeLookup: parseZrangeSelection,
  execute: (args, ctx) => {
    return rangeReply(args, ctx)
  },
})

export const zrangestoreCommand = defineCommand({
  name: 'zrangestore',
  schema: createZrangestoreSchema(),
  flags: ['write'],
  keys: args => [args.destination, args.key],
  checkBeforeLookup: parseZrangeSelection,
  execute: (args, ctx) => {
    const select = parseZrangeSelection(args, ctx)
    const source = ctx.db.readSortedSet(args.key)
    const entries = source ? select(source) : []
    if (entries.length === 0) {
      ctx.db.delete(args.destination)
      return integer(0)
    }

    // One write replacing whatever the destination held, like real Redis:
    // a single `zrangestore`, not `del` followed by it. The members go in
    // one by one, as zsetAdd() would (#512). Only the rank form tells
    // zsetTypeCreate() its length.
    storeZset(ctx.db, ctx.server, args.destination, (rules, replica) => {
      const own = replica && replicaValueOf(replica, ctx.db.id, args.key)
      const range = own?.type === 'zset' ? select(own) : entries
      return storedZsetByInsertion(
        Array.from(buildStoredMembers(range).values()),
        rules,
        args.by === 'index' ? range.length : null,
      )
    })
    return integer(entries.length)
  },
})

// ZREVRANGE is ZRANGE by rank with REV already set, as in zrangeGenericCommand.
export const zrevrangeCommand = defineCommand({
  name: 'zrevrange',
  schema: createZrangeSchema({ by: 'index', rev: true }),
  flags: ['readonly'],
  keys: args => [args.key],
  checkBeforeLookup: parseZrangeSelection,
  execute: (args, ctx) => {
    return rangeReply(args, ctx)
  },
})

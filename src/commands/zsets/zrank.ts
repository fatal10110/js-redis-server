import { asciiUpperCase } from '../../core/ascii-case'
import {
  defineCommand,
  type CommandIntrospection,
} from '../../core/command-definition'
import { t } from '../../core/command-schema'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import { RedisResult } from '../../core/redis-result'
import { RedisValue } from '../../core/redis-value'
import { getMemberRank } from '../../state/zset-order'
import { array, integer, scoreValue } from '../helpers'

type ZRankArgs = {
  key: Buffer
  member: Buffer
  withScore: boolean
}

const zrankLayout = { min: 2, max: 3, keys: [0] }
const zrankSchema = t.custom<ZRankArgs>(zrankLayout, (input, index, ctx) => {
  const remaining = input.length - index
  const maxArgs = ctx.profile.has('zrank.withscore') ? 3 : 2
  if (remaining < 2 || remaining > maxArgs) {
    throw new WrongNumberOfArgumentsError(ctx.commandName)
  }

  const key = input[index]
  const member = input[index + 1]
  if (!key || !member) {
    throw new WrongNumberOfArgumentsError(ctx.commandName)
  }

  const option = input[index + 2]
  if (option && asciiUpperCase(option.toString()) !== 'WITHSCORE') {
    throw errors.syntax()
  }

  return {
    value: { key, member, withScore: option !== undefined },
    nextIndex: input.length,
  }
})

// WITHSCORE arrived in 7.2; before it the parser above takes exactly
// `key member` and Redis reported arity 3.
const zrankIntrospection: CommandIntrospection = {
  arity: profile => (profile.has('zrank.withscore') ? -3 : 3),
}

function rankResponse(rank: number, score: number, withScore: boolean) {
  if (!withScore) {
    return integer(rank)
  }

  return array([RedisValue.integer(rank), scoreValue(score)])
}

/** With WITHSCORE the null stands for the pair, so it is an array (#870). */
function missResponse(withScore: boolean): RedisResult {
  return withScore
    ? RedisResult.create(RedisValue.nullArray())
    : RedisResult.nil()
}

export const zrankCommand = defineCommand({
  name: 'zrank',
  schema: zrankSchema,
  flags: ['readonly', 'fast'],
  introspection: zrankIntrospection,
  keys: args => [args.key],
  execute: (args, ctx) => {
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return missResponse(args.withScore)
    const entry = zset.members.get(args.member.toString('hex'))
    if (!entry) return missResponse(args.withScore)
    const rank = getMemberRank(zset, entry)
    return rankResponse(rank, entry.score, args.withScore)
  },
})

export const zrevrankCommand = defineCommand({
  name: 'zrevrank',
  schema: zrankSchema,
  flags: ['readonly', 'fast'],
  introspection: zrankIntrospection,
  keys: args => [args.key],
  execute: (args, ctx) => {
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return missResponse(args.withScore)
    const entry = zset.members.get(args.member.toString('hex'))
    if (!entry) return missResponse(args.withScore)
    const rank = zset.members.size - 1 - getMemberRank(zset, entry)
    return rankResponse(rank, entry.score, args.withScore)
  },
})

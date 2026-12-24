import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import { RedisValue } from '../../core/redis-value'
import { array, deferredArray, integer } from '../helpers'
import {
  createLexRangeSchema,
  membersInLexRange,
  parseLexBoundArg,
} from './lex'

/** Both bounds, which are parsed before the key is looked up. */
const lexBounds = (min: Buffer, max: Buffer) => ({
  min: parseLexBoundArg(min),
  max: parseLexBoundArg(max),
})

export const zrangebylexCommand = defineCommand({
  name: 'zrangebylex',
  schema: createLexRangeSchema(),
  flags: ['readonly'],
  keys: args => [args.key],
  checkBeforeLookup: args => lexBounds(args.first, args.second),
  execute: (args, ctx) => {
    const { min, max } = lexBounds(args.first, args.second)
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return array([])
    const matched = membersInLexRange(zset, min, max, { limit: args.limit })
    return deferredArray(matched.map(m => RedisValue.bulkString(m.member)))
  },
})

export const zrevrangebylexCommand = defineCommand({
  name: 'zrevrangebylex',
  schema: createLexRangeSchema(),
  flags: ['readonly'],
  keys: args => [args.key],
  // ZREVRANGEBYLEX takes bounds as `max min`.
  checkBeforeLookup: args => lexBounds(args.second, args.first),
  execute: (args, ctx) => {
    const { min, max } = lexBounds(args.second, args.first)
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return array([])
    const matched = membersInLexRange(zset, min, max, {
      rev: true,
      limit: args.limit,
    })
    return deferredArray(matched.map(m => RedisValue.bulkString(m.member)))
  },
})

export const zlexcountCommand = defineCommand({
  name: 'zlexcount',
  schema: t.object({ key: t.key(), min: t.bulk(), max: t.bulk() }),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  checkBeforeLookup: args => lexBounds(args.min, args.max),
  execute: (args, ctx) => {
    const { min, max } = lexBounds(args.min, args.max)
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return integer(0)
    return integer(membersInLexRange(zset, min, max).length)
  },
})

export const zremrangebylexCommand = defineCommand({
  name: 'zremrangebylex',
  schema: t.object({ key: t.key(), min: t.bulk(), max: t.bulk() }),
  flags: ['write'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const min = parseLexBoundArg(args.min)
    const max = parseLexBoundArg(args.max)
    const zset = ctx.db.readSortedSet(args.key)
    if (!zset) return integer(0)
    const toRemove = membersInLexRange(zset, min, max)
    ctx.db.updateSortedSet(args.key, set => {
      for (const { member } of toRemove) set.deleteMember(member)
    })
    return integer(toRemove.length)
  },
})

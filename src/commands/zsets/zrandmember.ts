import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import { RedisResult } from '../../core/redis-result'
import { RedisValue } from '../../core/redis-value'
import {
  array,
  bulk,
  clampRandomCount,
  parseRandomCount,
  randomElement,
  randomSample,
  scorePair,
  scorePairs,
} from '../helpers'
import { getSortedMembers } from './helpers'

type ZrandmemberArgs = {
  key: Buffer
  count?: number
  withScores: boolean
}

function createZrandmemberSchema() {
  const layout = { min: 1, keys: [0] }
  return t.custom<ZrandmemberArgs>(layout, (input, index, ctx) => {
    const key = input[index]
    if (!key) throw new WrongNumberOfArgumentsError(ctx.commandName)

    let cursor = index + 1
    let count: bigint | undefined
    let withScores = false

    if (cursor < input.length) {
      count = parseRandomCount(input[cursor]!)
      cursor++
      if (cursor < input.length) {
        if (asciiUpperCase(input[cursor]!.toString()) !== 'WITHSCORES') {
          throw errors.syntax()
        }
        withScores = true
        cursor++
      }
    }

    if (cursor < input.length) throw errors.syntax()
    return {
      value: {
        key,
        count:
          count === undefined ? undefined : clampRandomCount(count, withScores),
        withScores,
      },
      nextIndex: input.length,
    }
  })
}

export const zrandmemberCommand = defineCommand({
  name: 'zrandmember',
  schema: createZrandmemberSchema(),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const zset = ctx.db.readSortedSet(args.key)
    const { random } = ctx.server

    if (args.count === undefined) {
      if (!zset) return bulk(null)
      const pick = randomElement(
        zset.members.values(),
        zset.members.size,
        random,
      )
      return bulk(pick?.member ?? null)
    }

    if (!zset || zset.members.size === 0) return array([])
    if (args.count < 0) {
      const all = Array.from(zset.members.values())
      return RedisResult.create(
        args.withScores
          ? RedisValue.randomPairs(all.map(scorePair), -args.count, random)
          : RedisValue.randomPicks(
              all.map(entry => RedisValue.bulkString(entry.member)),
              -args.count,
              random,
            ),
      )
    }

    // A count that covers the set replies it from the highest rank down
    // (zuiInitIterator() starts at the tail); a sample goes up, as the
    // listpack is walked for it from 7.2.
    const ranked = Array.from(getSortedMembers(zset))
    const chosen =
      args.count >= ranked.length
        ? ranked.reverse()
        : randomSample(ranked, args.count, random)

    if (args.withScores) {
      return RedisResult.create(scorePairs(chosen))
    }
    return array(chosen.map(entry => RedisValue.bulkString(entry.member)))
  },
})

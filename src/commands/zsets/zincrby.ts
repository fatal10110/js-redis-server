import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import { errors } from '../../core/redis-error'
import { RedisResult } from '../../core/redis-result'
import { scoreValue } from '../helpers'
import {
  assertValidResultingScore,
  parseFloatArg,
  zsetEncodingRules,
} from './helpers'

const ZADD_OPTIONS = new Set(['NX', 'XX', 'GT', 'LT', 'CH', 'INCR'])

export const zincrbyCommand = defineCommand({
  name: 'zincrby',
  notifyEvent: 'zincr',
  schema: t.object({ key: t.key(), increment: t.string(), member: t.bulk() }),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    // Real Redis runs ZINCRBY through ZADD's parser (zaddGenericCommand): an
    // option word here is taken as an option, which leaves no score/member pair.
    if (ZADD_OPTIONS.has(asciiUpperCase(args.increment))) {
      throw errors.syntax()
    }

    const inc = parseFloatArg(args.increment, ctx.server.profile)
    const rules = zsetEncodingRules(ctx.server)
    const newScore = ctx.db.updateSortedSet(args.key, zset => {
      zset.prepareForAdd([args.member], rules)
      const existing = zset.getMember(args.member)
      // A new member takes the increment as is (zsetAdd): ZINCRBY -0 is -0.
      const score = existing ? existing.score + inc : inc
      assertValidResultingScore(score)
      // An equal score is no change (zsetAdd), so a stored -0 stays.
      if (!existing || existing.score !== score) {
        zset.addScore(args.member, score, rules)
      }
      return score
    })
    return RedisResult.create(scoreValue(newScore))
  },
})

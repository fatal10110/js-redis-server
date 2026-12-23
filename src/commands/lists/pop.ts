import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import { WrongNumberOfArgumentsError } from '../../core/redis-error'
import { popList } from './helpers'

/** Redis refuses an argument after the count before it reads the count. */
const popCountSchema = t.custom<number | undefined>(
  { min: 0, max: 1 },
  (input, index, ctx) => {
    if (input.length - index > 1) {
      throw new WrongNumberOfArgumentsError(ctx.commandName)
    }
    return t.optional(t.positiveCount()).parse(input, index, ctx)
  },
)

export const lpopCommand = defineCommand({
  name: 'lpop',
  schema: t.object({
    key: t.key(),
    count: popCountSchema,
  }),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => popList(args, ctx, 'left'),
})

export const rpopCommand = defineCommand({
  name: 'rpop',
  schema: t.object({
    key: t.key(),
    count: popCountSchema,
  }),
  flags: ['write', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => popList(args, ctx, 'right'),
})

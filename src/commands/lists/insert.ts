import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import { integer } from '../helpers'
import { listEncodingRules } from './helpers'

function insertPosition(): ReturnType<typeof t.custom<'before' | 'after'>> {
  return t.custom<'before' | 'after'>((input, index, ctx) => {
    const token = input[index]
    if (!token) {
      throw new WrongNumberOfArgumentsError(ctx.commandName)
    }

    const position = asciiUpperCase(token.toString())
    if (position !== 'BEFORE' && position !== 'AFTER') {
      throw errors.syntax()
    }

    return {
      value: position === 'BEFORE' ? 'before' : 'after',
      nextIndex: index + 1,
    }
  })
}

export const linsertCommand = defineCommand({
  name: 'linsert',
  schema: t.object({
    key: t.key(),
    position: t.withLayout(insertPosition(), { min: 1, max: 1 }),
    pivot: t.bulk(),
    element: t.bulk(),
  }),
  flags: ['write', 'denyoom'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const list = ctx.db.readList(args.key)
    if (!list) return integer(0)

    const length = ctx.db.updateList(args.key, list =>
      list.insertRelativeTo(
        args.pivot,
        args.element,
        args.position,
        listEncodingRules(ctx.server),
      ),
    )
    return integer(length)
  },
})

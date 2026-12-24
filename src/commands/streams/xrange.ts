import { asciiUpperToken } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t, type ParseContext } from '../../core/command-schema'
import { errors, WrongNumberOfArgumentsError } from '../../core/redis-error'
import type { RedisExecutionContext } from '../../core/redis-context'
import { RedisResult } from '../../core/redis-result'
import { deferredLength } from '../../core/deferred-length'
import { RedisValue } from '../../core/redis-value'
import type { StreamId } from '../../state/data-types'
import { parseClampedInt64Token } from '../helpers'
import { firstEntryAfter, firstEntryFrom } from './groups'
import { parseRangeId } from './ids'
import { entryToReply } from './replies'

type XrangeArgs = {
  key: Buffer
  start: StreamId
  end: StreamId
  count: number | null
}

/**
 * `key start end [COUNT n ...]` (XREVRANGE: `key end start ...`). Real Redis
 * reads the ids, the start before the end, and then the options before it
 * looks the key up, so a bad argument beats a missing key and a wrong type.
 */
function createXrangeSchema(reverse: boolean) {
  return t.custom<XrangeArgs>(
    { min: 3, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const key = input[index]
      const first = input[index + 1]
      const second = input[index + 2]
      if (!key || !first || !second) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      const start = parseRangeId((reverse ? second : first).toString(), true)
      const end = parseRangeId((reverse ? first : second).toString(), false)

      // A repeated COUNT is fine: the last one wins.
      let count: number | null = null
      for (let i = index + 3; i < input.length; i += 2) {
        const raw = input[i + 1]
        if (asciiUpperToken(input[i]) !== 'COUNT' || !raw) throw errors.syntax()
        count = parseClampedInt64Token(raw)
      }

      return { value: { key, start, end, count }, nextIndex: input.length }
    },
  )
}

function rangeReply(
  { key, start, end, count }: XrangeArgs,
  reverse: boolean,
  ctx: RedisExecutionContext,
): RedisResult {
  const stream = ctx.db.readStream(key)
  if (!stream) return RedisResult.create(RedisValue.array([]))

  // An existing stream answers a null array for a COUNT of 0 or less.
  if (count !== null && count <= 0) {
    return RedisResult.create(RedisValue.nullArray())
  }

  let from = firstEntryFrom(stream, start)
  let to = firstEntryAfter(stream, end)
  if (count !== null) {
    if (reverse) from = Math.max(from, to - count)
    else to = Math.min(to, from + count)
  }
  const items = stream.entries
    .slice(from, Math.max(from, to))
    .map(entry => entryToReply(entry.id, entry.fields))
  if (reverse) items.reverse()
  return RedisResult.create(deferredLength(RedisValue.array(items)))
}

export const xrangeCommand = defineCommand({
  name: 'xrange',
  schema: t.object({ args: createXrangeSchema(false) }),
  flags: ['readonly'],
  keys: args => [args.args.key],
  execute: (args, ctx) => rangeReply(args.args, false, ctx),
})

export const xrevrangeCommand = defineCommand({
  name: 'xrevrange',
  schema: t.object({ args: createXrangeSchema(true) }),
  flags: ['readonly'],
  keys: args => [args.args.key],
  execute: (args, ctx) => rangeReply(args.args, true, ctx),
})

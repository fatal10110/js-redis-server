import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t, type ParseContext } from '../../core/command-schema'
import { WrongNumberOfArgumentsError } from '../../core/redis-error'
import { RedisResult } from '../../core/redis-result'
import { RedisValue } from '../../core/redis-value'
import type { RedisStreamData } from '../../state/data-types'
import { parseClampedInt64Token } from '../helpers'
import { compareStreamId, exclusiveAware, parseRangeId } from './ids'
import { entryToReply } from './replies'

function rangeReply(
  stream: RedisStreamData | null,
  startTok: string,
  endTok: string,
  count: number | null,
  reverse: boolean,
): RedisValue {
  if (!stream) return RedisValue.array([])

  const start = parseRangeId(startTok, true)
  const end = parseRangeId(endTok, false)

  // An existing stream answers a null array for a COUNT of 0 or less.
  if (count !== null && count <= 0) return RedisValue.nullArray()

  const items: RedisValue[] = []
  for (const entry of stream.entries) {
    const afterStart = exclusiveAware(
      compareStreamId(entry.id, start.id),
      start.exclusive,
      true,
    )
    const beforeEnd = exclusiveAware(
      compareStreamId(entry.id, end.id),
      end.exclusive,
      false,
    )
    if (afterStart && beforeEnd) {
      items.push(entryToReply(entry.id, entry.fields))
    }
  }

  if (reverse) items.reverse()
  if (count !== null && items.length > count) {
    items.length = count
  }
  return RedisValue.array(items)
}

// Optional `COUNT <n>` tail for XRANGE/XREVRANGE. Returns null when absent.
function createCountSchema() {
  return t.custom<number | null>(
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      if (index >= input.length) {
        return { value: null, nextIndex: index }
      }
      if (asciiUpperCase(input[index].toString()) !== 'COUNT') {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      const raw = input[index + 1]
      if (raw === undefined) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      return { value: parseClampedInt64Token(raw), nextIndex: index + 2 }
    },
  )
}

export const xrangeCommand = defineCommand({
  name: 'xrange',
  schema: t.object({
    key: t.key(),
    start: t.string(),
    end: t.string(),
    count: createCountSchema(),
  }),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const stream = ctx.db.getStream(args.key)
    return RedisResult.create(
      rangeReply(stream, args.start, args.end, args.count, false),
    )
  },
})

export const xrevrangeCommand = defineCommand({
  name: 'xrevrange',
  schema: t.object({
    key: t.key(),
    end: t.string(),
    start: t.string(),
    count: createCountSchema(),
  }),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const stream = ctx.db.getStream(args.key)
    return RedisResult.create(
      rangeReply(stream, args.start, args.end, args.count, true),
    )
  },
})

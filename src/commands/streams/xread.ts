import { defineCommand } from '../../core/command-definition'
import { xreadGetKeys } from '../../core/key-specs'
import { t, type ParseContext } from '../../core/command-schema'
import type { RedisExecutionContext } from '../../core/redis-context'
import { RedisResult } from '../../core/redis-result'
import { RedisValue } from '../../core/redis-value'
import type {
  RedisStreamData,
  StoredView,
  StreamId,
} from '../../state/data-types'
import { compareStreamId, MIN_ID, parseExactId } from './ids'
import { entryToReply } from './replies'
import { blockOrTimeOut } from '../blocking'
import { blockOnReadyStreams } from './ready-streams'
import { parseXreadOptions } from './xread-options'

// XREAD [COUNT count] STREAMS key [key ...] id [id ...]
// `$` means "start after the stream's current last id"; `+` means "return the stream's latest entry".
type XreadStream = { key: Buffer; afterId: StreamId | '$' | '+' }

function createXreadSchema() {
  return t.custom<{
    count: number | null
    blockMs: number | null
    streams: XreadStream[]
  }>((input: readonly Buffer[], index: number, ctx: ParseContext) => {
    const options = parseXreadOptions(input, index, ctx, false)
    const { count, blockMs } = options
    const cursor = options.streamsStart
    const half = options.streamCount
    const streams: XreadStream[] = []
    for (let i = 0; i < half; i++) {
      const key = input[cursor + i]
      const idTok = input[cursor + half + i].toString()
      let afterId: XreadStream['afterId']
      if (idTok === '$') {
        afterId = '$'
      } else if (idTok === '+' && ctx.profile.has('xread.plus-id')) {
        afterId = '+'
      } else {
        afterId = parseExactId(idTok)
      }
      streams.push({ key, afterId })
    }

    return { value: { count, blockMs, streams }, nextIndex: input.length }
  })
}

type ResolvedXreadStream =
  | { key: Buffer; kind: 'after'; afterId: StreamId }
  | { key: Buffer; kind: 'latest' }

function entriesAfter(
  stream: StoredView<RedisStreamData>,
  afterId: StreamId,
  count: number | null,
): RedisValue[] {
  const entries: RedisValue[] = []
  for (const entry of stream.entries) {
    if (compareStreamId(entry.id, afterId) <= 0) continue
    entries.push(entryToReply(entry.id, entry.fields))
    if (count !== null && count > 0 && entries.length >= count) break
  }
  return entries
}

function readStreamEntries(
  streams: ResolvedXreadStream[],
  count: number | null,
  ctx: RedisExecutionContext,
): RedisResult | null {
  const results: [RedisValue, RedisValue][] = []

  for (const request of streams) {
    const { key } = request
    const stream = ctx.db.readStream(key)
    if (!stream) continue

    let entries: RedisValue[] = []

    if (request.kind === 'latest') {
      const entry = stream.entries.at(-1)
      if (entry) {
        entries.push(entryToReply(entry.id, entry.fields))
      }
    } else {
      entries = entriesAfter(stream, request.afterId, count)
    }

    if (entries.length > 0) {
      results.push([RedisValue.bulkString(key), RedisValue.array(entries)])
    }
  }

  return results.length > 0
    ? RedisResult.create(RedisValue.mapPairs(results))
    : null
}

/**
 * Serve a client blocked on `key` before 7.2: whenever the stream's last id is
 * past the one the client waits after, even with no entry left to deliver.
 */
function serveReadyStream(
  key: Buffer,
  streams: ResolvedXreadStream[],
  count: number | null,
  ctx: RedisExecutionContext,
): RedisResult | null {
  const request = streams.find(s => s.key.equals(key))
  if (request?.kind !== 'after' || ctx.db.getType(key) !== 'stream') return null

  const stream = ctx.db.readStream(key)
  if (!stream || compareStreamId(stream.lastId, request.afterId) <= 0) {
    return null
  }
  const entries = entriesAfter(stream, request.afterId, count)
  return RedisResult.create(
    RedisValue.mapPairs([
      [RedisValue.bulkString(key), RedisValue.array(entries)],
    ]),
  )
}

export const xreadCommand = defineCommand({
  name: 'xread',
  rawKeys: xreadGetKeys,
  schema: t.object({ args: t.withLayout(createXreadSchema(), { min: 3 }) }),
  flags: ['readonly'],
  keys: args => args.args.streams.map(s => s.key),
  execute: (args, ctx) => {
    const { count, blockMs, streams } = args.args

    // Resolve '$' to the stream's current last ID before any blocking,
    // so entries added after this call (not before) are returned.
    const resolved: ResolvedXreadStream[] = streams.map(s => {
      if (s.afterId === '+') {
        return { key: s.key, kind: 'latest' }
      }

      return {
        key: s.key,
        kind: 'after',
        afterId:
          s.afterId === '$'
            ? (ctx.db.readStream(s.key)?.lastId ?? MIN_ID)
            : s.afterId,
      }
    })

    const immediate = readStreamEntries(resolved, count, ctx)
    if (immediate || blockMs === null)
      return immediate ?? RedisResult.create(RedisValue.nullArray())

    const keys = resolved.map(s => s.key)
    const timeoutMs = blockMs === 0 ? undefined : blockMs
    const timedOut = () => RedisResult.create(RedisValue.nullArray())
    if (!ctx.server.profile.has('blocking.reexecute-on-wake')) {
      return blockOnReadyStreams(
        ctx,
        keys,
        timeoutMs,
        key => serveReadyStream(key, resolved, count, ctx),
        timedOut,
      )
    }

    // From a script (7.4+; earlier ones are refused while parsing) this is
    // the timeout reply at once, even with BLOCK 0 (#563).
    return blockOrTimeOut(
      ctx,
      {
        keys,
        type: 'stream',
        timeoutMs,
        attempt: () => readStreamEntries(resolved, count, ctx),
      },
      timedOut,
    )
  },
})

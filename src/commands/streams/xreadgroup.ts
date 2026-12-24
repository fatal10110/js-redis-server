import { defineCommand } from '../../core/command-definition'
import { xreadGetKeys } from '../../core/key-specs'
import { t, type ParseContext } from '../../core/command-schema'
import type { RedisExecutionContext } from '../../core/redis-context'
import { RedisResult } from '../../core/redis-result'
import { deferredLength } from '../../core/deferred-length'
import { RedisValue } from '../../core/redis-value'
import type { StreamId } from '../../state/data-types'
import { RedisCommandError } from '../../core/redis-error'
import {
  createConsumerIfMissing,
  requireStreamGroup,
  streamGroup,
  streamLagRules,
} from './groups'
import { compareStreamId, MAX_ID, parseExactId } from './ids'
import { bulkString, deletedEntryToReply, entryToReply } from './replies'
import { blockOrTimeOut } from '../blocking'
import { blockOnReadyStreams, signalsReadyStream } from './ready-streams'
import { idOrRefusal, parseXreadOptions } from './xread-options'

type XreadGroupId = StreamId | '>'
type XreadGroupStream = { key: Buffer; id: XreadGroupId }
type XreadGroupArgStream = {
  key: Buffer
  id: XreadGroupId | RedisCommandError
}

/**
 * `$` (and, where `XREAD ... +` exists, `+`) is refused for XREADGROUP with its
 * own error. The highest id is how real Redis stores `>`, so given explicitly
 * it means the same.
 */
function parseXreadGroupId(token: string, ctx: ParseContext): XreadGroupId {
  if (token === '>') return '>'
  if (token === '$' || (token === '+' && ctx.profile.has('xread.plus-id'))) {
    throw new RedisCommandError(
      `The ${token} ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The ${token} ID would just return an empty result set.`,
    )
  }
  const id = parseExactId(token)
  return compareStreamId(id, MAX_ID) === 0 ? '>' : id
}

function createXreadGroupSchema() {
  return t.custom<{
    group: Buffer
    consumer: Buffer
    count: number | null
    blockMs: number | null
    noack: boolean
    streams: XreadGroupArgStream[]
  }>((input: readonly Buffer[], index: number, ctx: ParseContext) => {
    const options = parseXreadOptions(input, index, ctx, true)
    const { count, blockMs, noack } = options
    // parseXreadOptions guarantees GROUP for XREADGROUP.
    const group = options.group as Buffer
    const consumer = options.consumer as Buffer
    const cursor = options.streamsStart
    const half = options.streamCount
    const streams: XreadGroupArgStream[] = []
    for (let i = 0; i < half; i++) {
      streams.push({
        key: input[cursor + i],
        id: idOrRefusal(() =>
          parseXreadGroupId(input[cursor + half + i].toString(), ctx),
        ),
      })
    }

    return {
      value: { group, consumer, count, blockMs, noack, streams },
      nextIndex: input.length,
    }
  })
}

/**
 * Each stream's type and group checks, then its id, stream by stream as real
 * Redis does: a bad id behind a missing group is a NOGROUP.
 */
function resolveGroupStreams(
  groupName: Buffer,
  streams: XreadGroupArgStream[],
  ctx: RedisExecutionContext,
): XreadGroupStream[] {
  return streams.map(({ key, id }) => {
    requireStreamGroup(ctx.db.readStream(key), key, groupName, 'XREADGROUP')
    if (id instanceof RedisCommandError) throw id
    return { key, id }
  })
}

/** Deliver one stream's entries to the consumer, creating it if missing. */
function deliverEntries(
  groupName: Buffer,
  consumerName: Buffer,
  { key, id }: XreadGroupStream,
  count: number | null,
  noack: boolean,
  now: number,
  ctx: RedisExecutionContext,
): RedisValue[] {
  const { profile } = ctx.server
  createConsumerIfMissing(
    ctx.db,
    key,
    groupName,
    consumerName,
    now,
    profile,
    noack ? 'xgroup' : null,
  )
  const delivered = ctx.db.updateStream(key, stream => {
    const group = requireStreamGroup(stream.value, key, groupName, 'XREADGROUP')
    return stream.readGroup(
      group,
      consumerName,
      id,
      {
        count,
        noack,
        lagRules: streamLagRules(profile),
        propagatesGroupId:
          noack || profile.has('xreadgroup.propagates-group-id'),
        announcesConsumer: profile.has('stream.implicit-consumer-event'),
      },
      now,
    )
  })

  return delivered.map(item =>
    item.fields === null
      ? deletedEntryToReply(item.id)
      : entryToReply(item.id, item.fields),
  )
}

function readGroupEntries(
  groupName: Buffer,
  consumerName: Buffer,
  streams: XreadGroupStream[],
  count: number | null,
  noack: boolean,
  ctx: RedisExecutionContext,
): RedisResult | null {
  const now = ctx.server.clock.now()
  const results: [RedisValue, RedisValue][] = []

  for (const { key } of streams) {
    requireStreamGroup(ctx.db.readStream(key), key, groupName, 'XREADGROUP')
  }

  // 7.2+ creates the consumer before it looks for anything to deliver.
  // Through 7.0 a stream is only served (and the consumer only created or
  // refreshed) for a history read or when it holds an entry past the group's
  // last-delivered id, so an empty `>` read leaves a missing consumer missing
  // (#498).
  const eagerConsumer = ctx.server.profile.has('stream.consumer-active-time')
  for (const { key, id } of streams) {
    if (!eagerConsumer && id === '>' && !hasUndelivered(ctx, key, groupName)) {
      continue
    }
    const entries = deliverEntries(
      groupName,
      consumerName,
      { key, id },
      count,
      noack,
      now,
      ctx,
    )
    if (entries.length > 0 || id !== '>') {
      results.push([bulkString(key), deferredLength(RedisValue.array(entries))])
    }
  }

  return results.length > 0
    ? RedisResult.create(deferredLength(RedisValue.mapPairs(results)))
    : null
}

function hasUndelivered(
  ctx: RedisExecutionContext,
  key: Buffer,
  groupName: Buffer,
): boolean {
  const stream = ctx.db.readStream(key)
  const group = requireStreamGroup(stream, key, groupName, 'XREADGROUP')
  const last = stream?.entries[stream.entries.length - 1]
  return (
    last !== undefined && compareStreamId(last.id, group.lastDeliveredId) > 0
  )
}

/**
 * Serve a client blocked on `key` before 7.2. A group that is gone is an
 * error, and from 7.0 so is a key that is no longer a stream (6.2 stays
 * blocked). The client is served whenever the stream's last id is past the
 * group's, even with no entry left to deliver.
 */
function serveReadyStream(
  groupName: Buffer,
  consumerName: Buffer,
  key: Buffer,
  count: number | null,
  noack: boolean,
  ctx: RedisExecutionContext,
): RedisResult | null {
  const stream =
    ctx.db.getType(key) === 'stream' ? ctx.db.readStream(key) : null
  if (!stream) {
    if (!ctx.server.profile.has('xreadgroup.unblocked-error')) return null
    throw new RedisCommandError('the stream key no longer exists', 'UNBLOCKED')
  }

  const group = streamGroup(stream, groupName)
  if (!group) {
    throw new RedisCommandError(
      'the consumer group this client was blocked on no longer exists',
      'NOGROUP',
    )
  }
  if (compareStreamId(stream.lastId, group.lastDeliveredId) <= 0) return null

  const entries = deliverEntries(
    groupName,
    consumerName,
    { key, id: '>' },
    count,
    noack,
    ctx.server.clock.now(),
    ctx,
  )
  return RedisResult.create(
    RedisValue.mapPairs([[bulkString(key), RedisValue.array(entries)]]),
  )
}

function blockingXreadGroup(
  groupName: Buffer,
  consumerName: Buffer,
  streams: XreadGroupStream[],
  count: number | null,
  noack: boolean,
  blockMs: number,
  ctx: RedisExecutionContext,
): RedisResult | Promise<RedisResult> {
  const keys = streams.map(s => s.key)
  const timeoutMs = blockMs === 0 ? undefined : blockMs
  const timedOut = () => RedisResult.create(RedisValue.nullArray())
  if (!ctx.server.profile.has('blocking.reexecute-on-wake')) {
    return blockOnReadyStreams(
      ctx,
      keys,
      timeoutMs,
      key => serveReadyStream(groupName, consumerName, key, count, noack, ctx),
      timedOut,
    )
  }

  // From a script (7.4+; earlier ones are refused while parsing) this is the
  // timeout reply at once, even with BLOCK 0 (#563).
  return blockOrTimeOut(
    ctx,
    {
      keys,
      // No `type`: every signal that a key is ready makes real Redis 7.2+
      // re-execute XREADGROUP, whatever the key now holds.
      // A stream overwritten with another type unblocks it with WRONGTYPE; one
      // deleted (DEL, expiry, RENAME, FLUSHDB) or whose group is destroyed
      // unblocks it with NOGROUP.
      wakesOn: signalsReadyStream,
      timeoutMs,
      attempt: () =>
        readGroupEntries(groupName, consumerName, streams, count, noack, ctx),
    },
    timedOut,
  )
}

export const xreadgroupCommand = defineCommand({
  name: 'xreadgroup',
  rawKeys: xreadGetKeys,
  schema: t.object({
    args: t.withLayout(createXreadGroupSchema(), { min: 6 }),
  }),
  flags: ['write', 'blocking'],
  capabilities: { blocking: true },
  keys: args => args.args.streams.map(s => s.key),
  execute: (args, ctx) => {
    const { group, consumer, count, blockMs, noack } = args.args
    const streams = resolveGroupStreams(group, args.args.streams, ctx)
    const immediate = readGroupEntries(
      group,
      consumer,
      streams,
      count,
      noack,
      ctx,
    )
    if (
      immediate ||
      blockMs === null ||
      streams.some(stream => stream.id !== '>')
    ) {
      return immediate ?? RedisResult.create(RedisValue.nullArray())
    }

    return blockingXreadGroup(
      group,
      consumer,
      streams,
      count,
      noack,
      blockMs,
      ctx,
    )
  },
})

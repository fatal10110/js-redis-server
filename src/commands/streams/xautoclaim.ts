import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t, type ParseContext } from '../../core/command-schema'
import { INT64_MAX } from '../../core/int64'
import {
  RedisCommandError,
  WrongNumberOfArgumentsError,
  errors,
} from '../../core/redis-error'
import { deferredLength } from '../../core/deferred-length'
import { RedisValue } from '../../core/redis-value'
import type { CompatibilityProfile } from '../../core/compatibility'
import type { StreamId } from '../../state/data-types'
import { array, parseInt64InRange } from '../helpers'
import { createConsumerIfMissing, requireStreamGroup } from './groups'
import { parseLongLong, parseRangeId } from './ids'
import { entryToReply, streamIdValue } from './replies'

type XautoclaimArgs = {
  key: Buffer
  group: Buffer
  consumer: Buffer
  minIdle: Buffer
  start: Buffer
  options: readonly Buffer[]
}

type XautoclaimOptions = {
  minIdleMs: number
  start: StreamId
  count: number
  attempts: number
  justId: boolean
}

function createXautoclaimSchema() {
  return t.custom<XautoclaimArgs>(
    { min: 5, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const [key, group, consumer, minIdle, start, ...options] =
        input.slice(index)
      if (!key || !group || !consumer || !minIdle || !start) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      return {
        value: { key, group, consumer, minIdle, start, options },
        nextIndex: input.length,
      }
    },
  )
}

/**
 * Real Redis looks the key up, then checks every argument, each with its own
 * message, and only then the type and the group: a bad argument beats
 * WRONGTYPE / NOGROUP but the lookup counts (redis@7.4.4 t_stream.c:3357-3411,
 * #860). So `execute` parses them, not the schema.
 */
function parseXautoclaimOptions(
  { minIdle: rawMinIdle, start: rawStart, options }: XautoclaimArgs,
  profile: CompatibilityProfile,
): XautoclaimOptions {
  const minIdle = parseLongLong(
    rawMinIdle,
    'Invalid min-idle-time argument for XAUTOCLAIM',
  )
  const start = parseRangeId(rawStart.toString(), true)

  let count = 100n
  let justId = false
  for (let i = 0; i < options.length; i++) {
    const option = asciiUpperCase(options[i].toString())
    if (option === 'COUNT' && i + 1 < options.length) {
      count = parseXautoclaimCount(options[++i], profile)
    } else if (option === 'JUSTID') {
      justId = true
    } else {
      throw errors.syntax()
    }
  }

  return {
    minIdleMs: minIdle < 0n ? 0 : Number(minIdle),
    start,
    count: Number(count),
    attempts: autoclaimAttempts(count),
    justId,
  }
}

// Real Redis: COUNT is a long in [1, LONG_MAX / 16] from 7.0 (it allocates
// the deleted-ids array up front), in [1, LONG_MAX] on 6.2, and anything else
// — including a non-integer — is `ERR COUNT must be > 0`.
function parseXautoclaimCount(
  token: Buffer,
  profile: CompatibilityProfile,
): bigint {
  const max = profile.has('stream.xautoclaim-deleted-ids')
    ? INT64_MAX / 16n
    : INT64_MAX
  return parseInt64InRange(
    token,
    1n,
    max,
    () => new RedisCommandError('COUNT must be > 0'),
  )
}

// Real Redis examines at most `count * 10` pending entries, computed as a C
// long. On 6.2 COUNT goes up to LONG_MAX, so the product can wrap: a negative
// result never reaches 0 and means no limit, a positive one is the limit
// (COUNT 1844674407370955162 examines 4).
function autoclaimAttempts(count: bigint): number {
  const attempts = BigInt.asIntN(64, count * 10n)
  return attempts < 0n ? Infinity : Number(attempts)
}

export const xautoclaimCommand = defineCommand({
  name: 'xautoclaim',
  since: { redis: '6.2.0', valkey: '7.2.0' },
  schema: t.object({ args: createXautoclaimSchema() }),
  flags: ['write'],
  keys: args => [args.args.key],
  execute: (args, ctx) => {
    const command = args.args
    const options = parseXautoclaimOptions(command, ctx.server.profile)
    const now = ctx.server.clock.now()
    const includeDeletedIds = ctx.server.profile.has(
      'stream.xautoclaim-deleted-ids',
    )
    requireStreamGroup(
      ctx.db.readStream(command.key),
      command.key,
      command.group,
    )
    // 7.2+ creates the consumer up front; through 7.0 only once an entry is
    // claimed (#498), below.
    const eagerConsumer = ctx.server.profile.has('stream.consumer-active-time')
    if (eagerConsumer) {
      createConsumerIfMissing(
        ctx.db,
        command.key,
        command.group,
        command.consumer,
        now,
        ctx.server.profile,
        null,
      )
    }
    const result = ctx.db.updateStream(command.key, stream => {
      const group = requireStreamGroup(stream.value, command.key, command.group)
      return stream.autoClaim(
        group,
        command.consumer,
        {
          ...options,
          cleanDeletedEntries: includeDeletedIds,
          announcesConsumer: ctx.server.profile.has(
            'stream.implicit-consumer-event',
          ),
          eagerConsumer,
        },
        now,
      )
    })
    if (!eagerConsumer && result.claimed.length > 0) {
      createConsumerIfMissing(
        ctx.db,
        command.key,
        command.group,
        command.consumer,
        now,
        ctx.server.profile,
        'xclaim',
      )
    }

    const claimed = result.claimed.map(entry =>
      options.justId
        ? streamIdValue(entry.id)
        : entry.fields === null
          ? RedisValue.bulkString(null)
          : entryToReply(entry.id, entry.fields),
    )
    const deleted = result.deleted.map(id => streamIdValue(id))

    const reply = [
      deferredLength(streamIdValue(result.nextStartId)),
      deferredLength(RedisValue.array(claimed)),
    ]
    if (includeDeletedIds) {
      reply.push(RedisValue.array(deleted))
    }
    return array(reply)
  },
})

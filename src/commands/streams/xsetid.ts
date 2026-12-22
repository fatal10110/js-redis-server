import { asciiUpperToken } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t, type ParseContext } from '../../core/command-schema'
import {
  RedisCommandError,
  WrongNumberOfArgumentsError,
  errors,
} from '../../core/redis-error'
import type { RedisExecutionContext } from '../../core/redis-context'
import type { StreamId } from '../../state/data-types'
import { ok, parseInt64Token } from '../helpers'
import { compareStreamId, MIN_ID, parseExactId } from './ids'

type XsetidArgs = {
  key: Buffer
  rawId: Buffer
  options: readonly Buffer[]
}

function createXsetidSchema() {
  return t.custom<XsetidArgs>(
    { min: 2, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const key = input[index]
      const rawId = input[index + 1]
      if (!key || !rawId) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      const options = input.slice(index + 2)
      // ENTRIESADDED / MAXDELETEDID are 7.0+: 6.2 takes exactly `key id`.
      if (options.length > 0 && !ctx.profile.has('xsetid.entries-added')) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      return { value: { key, rawId, options }, nextIndex: input.length }
    },
  )
}

/** The options left to right, a MAXDELETEDID checked against `id` on the way. */
function parseXsetidOptions(
  id: StreamId,
  options: readonly Buffer[],
): { entriesAdded: bigint | null; maxDeletedId: StreamId | null } {
  let entriesAdded: bigint | null = null
  let maxDeletedId: StreamId | null = null
  for (let i = 0; i < options.length; i += 2) {
    const option = asciiUpperToken(options[i])
    const raw = options[i + 1]
    if (option === 'ENTRIESADDED' && raw) {
      entriesAdded = parseInt64Token(raw)
      if (entriesAdded < 0n) {
        throw new RedisCommandError('entries_added must be positive')
      }
      continue
    }

    if (option === 'MAXDELETEDID' && raw) {
      maxDeletedId = parseExactId(raw.toString())
      if (compareStreamId(id, maxDeletedId) < 0) {
        throw new RedisCommandError(
          'The ID specified in XSETID is smaller than the provided max_deleted_entry_id',
        )
      }
      continue
    }

    throw errors.syntax()
  }

  // 0-0 is real Redis' "not given".
  if (maxDeletedId && compareStreamId(maxDeletedId, MIN_ID) === 0) {
    maxDeletedId = null
  }
  return { entriesAdded, maxDeletedId }
}

function requireStream(key: Buffer, ctx: RedisExecutionContext) {
  const stream = ctx.db.readStream(key)
  if (!stream) throw errors.noSuchKey()
  return stream
}

export const xsetidCommand = defineCommand({
  name: 'xsetid',
  schema: t.object({ args: createXsetidSchema() }),
  flags: ['write', 'fast'],
  introspection: {
    arity: profile => (profile.has('xsetid.entries-added') ? -3 : 3),
  },
  keys: args => [args.args.key],
  execute: (args, ctx) => {
    const { key, rawId, options } = args.args
    const { profile } = ctx.server
    // 6.2 looks the key up before it reads the id; 7.0+ reads every argument
    // first.
    if (!profile.has('xsetid.entries-added')) requireStream(key, ctx)
    const id = parseExactId(rawId.toString())
    const { entriesAdded, maxDeletedId } = parseXsetidOptions(id, options)
    const stream = requireStream(key, ctx)

    if (
      profile.has('xsetid.max-deleted-check') &&
      compareStreamId(id, stream.maxDeletedEntryId) < 0
    ) {
      throw new RedisCommandError(
        'The ID specified in XSETID is smaller than current max_deleted_entry_id',
      )
    }

    // The top item is the last entry still there, not the last generated id.
    const top = stream.entries.at(-1)
    if (top && compareStreamId(id, top.id) < 0) {
      throw errors.xsetidSmallerThanTop()
    }
    if (entriesAdded !== null && entriesAdded < stream.entries.length) {
      throw new RedisCommandError(
        'The entries_added specified in XSETID is smaller than the target stream length',
      )
    }

    ctx.db.updateStream(key, writable => {
      writable.setId(id, { entriesAdded, maxDeletedId })
    })

    return ok()
  },
})

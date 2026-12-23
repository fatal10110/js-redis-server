import { equalsAscii } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import type { RedisExecutionContext } from '../core/redis-context'
import { RedisCommandError, errors } from '../core/redis-error'
import { ok, simpleString } from './helpers'

const SAVE_IN_PROGRESS = 'Background save already in progress'

export const saveCommand = defineCommand({
  name: 'save',
  schema: t.object({}),
  flags: ['admin', 'noscript'],
  keys: () => [],
  execute: (_args, ctx) => {
    const { persistence } = ctx.server
    if (persistence.child === 'rdb') {
      throw new RedisCommandError(SAVE_IN_PROGRESS)
    }
    persistence.saved()
    return ok()
  },
})

export const bgsaveCommand = defineCommand({
  name: 'bgsave',
  schema: t.object({
    args: t.variadic(t.bulk()),
  }),
  flags: ['admin', 'noscript'],
  keys: () => [],
  execute: ({ args }, ctx) => {
    const { persistence } = ctx.server
    const option = parseBgsaveOption(args, ctx)

    if (option === 'cancel') {
      if (!persistence.saveScheduled) {
        throw new RedisCommandError(
          'Background saving is currently not in progress or scheduled',
        )
      }
      persistence.saveScheduled = false
      return simpleString('Scheduled background saving cancelled')
    }

    if (persistence.child === 'rdb') {
      throw new RedisCommandError(SAVE_IN_PROGRESS)
    }
    const deferred = waitsForExec(ctx)
    if (persistence.child === 'aof' && option !== 'schedule') {
      throw new RedisCommandError(
        "Another child process is active (AOF?): can't BGSAVE right now. " +
          'Use BGSAVE SCHEDULE in order to schedule a BGSAVE whenever possible.',
      )
    }

    if (deferred || persistence.child === 'aof') {
      persistence.saveScheduled = true
      return simpleString('Background saving scheduled')
    }
    if (ctx.transactionReplay) {
      persistence.child = 'rdb'
    } else {
      persistence.saved()
    }
    return simpleString('Background saving started')
  },
})

export const bgrewriteaofCommand = defineCommand({
  name: 'bgrewriteaof',
  schema: t.object({}),
  flags: ['admin', 'noscript'],
  keys: () => [],
  execute: (_args, ctx) => {
    const { persistence } = ctx.server
    if (persistence.child === 'aof') {
      throw new RedisCommandError(
        'Background append only file rewriting already in progress',
      )
    }
    if (persistence.child === 'rdb' || waitsForExec(ctx)) {
      return simpleString('Background append only file rewriting scheduled')
    }
    if (ctx.transactionReplay) {
      persistence.child = 'aof'
    }
    return simpleString('Background append only file rewriting started')
  },
})

/** From 7.0 no child is forked inside EXEC: the job is scheduled instead. */
function waitsForExec(ctx: RedisExecutionContext): boolean {
  return (
    ctx.transactionReplay === true &&
    ctx.server.profile.has('persistence.scheduled-in-exec')
  )
}

function parseBgsaveOption(
  args: readonly Buffer[],
  ctx: RedisExecutionContext,
): 'schedule' | 'cancel' | null {
  if (args.length === 0) {
    return null
  }
  if (args.length === 1) {
    if (equalsAscii(args[0], 'schedule')) {
      return 'schedule'
    }
    if (
      equalsAscii(args[0], 'cancel') &&
      ctx.server.profile.has('bgsave.cancel')
    ) {
      return 'cancel'
    }
  }
  throw errors.syntax()
}

export const persistenceCommands = [
  saveCommand,
  bgsaveCommand,
  bgrewriteaofCommand,
]

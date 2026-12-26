import { monotonicNanos } from './clock'
import type { CommandPlan } from './command-definition'
import type { ParkHandler, RedisExecutionContext } from './redis-context'
import type { RedisResult } from './redis-result'
import type { RedisValue } from './redis-value'
import { latencyBucket } from '../state/server-stats'

/** Follows one planned command for INFO; see {@link accountCommandStats}. */
export interface CommandStatsAccount {
  /** The policies let the command run: it is called now. */
  called(): void
  /** `park`, minus the time parked; as it is in EXEC, where none blocks. */
  watchPark(park: ParkHandler): ParkHandler
  /** It blocked, and a policy refused it when a key woke it (7.2+). */
  refusedOnRerun(): void
  /** The command is done: run, queued or refused. */
  finish(result: RedisResult): void
}

/** Their errors can be ones a `redis.call` got, which are counted already. */
const SCRIPT_COMMANDS: ReadonlySet<string> = new Set([
  'eval',
  'eval_ro',
  'evalsha',
  'evalsha_ro',
  'fcall',
  'fcall_ro',
])

/**
 * Count a command as `call()` and `rejectCommand()` do
 * (redis@7.0.15:src/server.c:3282-3570). `name` is the command table's name
 * for it, `container|subcommand` from 7.0.
 *
 * - One that runs counts as it ends, so INFO never counts itself. An error
 *   makes it a failed call, unless a command it ran itself (EXEC's queue, a
 *   script's calls) is charged with that error already.
 * - One a policy refuses is a rejected call, also when it had blocked and is
 *   refused as it runs again. A queued one is nothing yet.
 * - One that blocks counts once it is served or timed out from 7.2, which runs
 *   it again (`blocking.reexecute-on-wake`), and as it blocks before, when only
 *   its end adds to it (`updateStatsOnUnblock`): no failure on 6.2, no latency
 *   for a timeout. In EXEC none blocks, so one that finds nothing is a call
 *   like any other (`CLIENT_BLOCKED`, redis@7.0.15:src/server.c:3469).
 * - The error CLIENT UNBLOCK sends is an error of CLIENT UNBLOCK, which counted
 *   it. The blocked command failed, on 7.0 for an UNBLOCK with TIMEOUT too, or
 *   was rejected (Valkey 8.1+). The MOVED or CLUSTERDOWN of a slot that left
 *   the node ends it the same way, but is counted here, and is no failure
 *   before 7.2
 *   (`clientsCronHandleTimeout`, redis@7.0.15 timeout.c:75).
 */
export function accountCommandStats(
  name: string,
  plan: CommandPlan,
  ctx: RedisExecutionContext,
): CommandStatsAccount {
  const { stats, profile } = ctx.server
  const isScript = SCRIPT_COMMANDS.has(plan.definition.name)
  // The errors inside EXEC's reply are the queued commands' own.
  const isExec = plan.definition.name === 'exec'
  const reexecutes = profile.has('blocking.reexecute-on-wake')
  let ran = false
  let refused = false
  let resumedAt = 0n
  let busyNanos = 0n
  let parked: 'no' | 'timed-out' | 'woken' | 'unblocked' = 'no'

  const countCall = () => {
    stats.command(name).calls++
    stats.commandsProcessed++
  }

  const countErrors = (value: RedisValue) => {
    for (const error of errorsIn(value, !isExec)) {
      const text = errorText(error)
      if (isScript && passedOn(text, stats.scriptErrors)) {
        stats.command(name).failedCalls++
      } else {
        stats.countError(text, isScript)
      }
    }
    if (stats.takeNewErrors()) stats.command(name).failedCalls++
  }

  const countUnblocked = (value: RedisValue) => {
    const isError = value.kind === 'error'
    if (isError && (value.code === 'MOVED' || value.code === 'CLUSTERDOWN')) {
      stats.countError(errorText(value))
      stats.takeNewErrors()
      if (!reexecutes) return
    }
    if (!profile.has('info.blocked-failures-counted')) return
    if (reexecutes && !isError) return
    if (profile.has('info.unblocked-rejected')) {
      stats.command(name).rejectedCalls++
    } else {
      stats.command(name).failedCalls++
    }
  }

  const countBlockedErrors = (value: RedisValue) => {
    const { failedCalls } = stats.command(name)
    countErrors(value)
    if (!profile.has('info.blocked-failures-counted')) {
      stats.command(name).failedCalls = failedCalls
    }
  }

  return {
    called() {
      ran = true
      stats.takeNewErrors()
      if (isScript) stats.scriptErrors.clear()
      resumedAt = monotonicNanos()
    },
    watchPark(park) {
      if (ctx.transactionReplay) return park
      return async request => {
        busyNanos += monotonicNanos() - resumedAt
        if (parked === 'no' && !reexecutes) countCall()
        try {
          const woken = await park(request)
          // CLIENT UNBLOCK takes the command off the list as it wakes it.
          if (woken === null) parked = 'timed-out'
          else if (ctx.session.attributes.blockedCommands.size > 0) {
            parked = 'woken'
          } else parked = 'unblocked'
          return woken
        } finally {
          // The errors of the commands that ran meanwhile are not this one's.
          stats.takeNewErrors()
          resumedAt = monotonicNanos()
        }
      }
    },
    refusedOnRerun() {
      refused = true
    },
    finish({ value }) {
      if (!ran || refused) {
        if (value.kind === 'error') countRefusal(name, value, ctx)
        return
      }

      busyNanos += monotonicNanos() - resumedAt
      if (parked === 'unblocked') countUnblocked(value)
      else if (parked !== 'no') countBlockedErrors(value)
      else countErrors(value)
      if (parked === 'no' || reexecutes) countCall()

      const command = stats.command(name)
      const usec = Number(busyNanos / 1000n)
      command.usec += usec
      if (parked === 'timed-out' && !reexecutes) return
      if (!stats.latencyTracking) return
      const bucket = latencyBucket(usec)
      command.latencies.set(bucket, (command.latencies.get(bucket) ?? 0) + 1)
    },
  }
}

/**
 * Count the refusal of a command that was looked up (`name`) or was not
 * (`null`): its error, and a rejected call of the command. In a script, 6.2
 * counts neither, and later versions count the error the script gets, which
 * for a cluster redirection has the code ERR
 * (redis@7.0.15:src/script.c:575-577).
 */
export function countRefusal(
  name: string | null,
  error: ErrorValue,
  ctx: RedisExecutionContext,
  inScript = ctx.inScript === true,
): void {
  const { stats, profile } = ctx.server
  if (inScript && !profile.has('info.script-refusals-counted')) return

  const keepsCode = error.code === 'READONLY' || error.code === 'NOREPLICAS'
  const code = inScript && !keepsCode ? 'ERR' : error.code
  stats.countError(errorText({ ...error, code }))
  if (name !== null) stats.command(name).rejectedCalls++
  // A script's calls run inside its own: do not charge it with this error.
  if (inScript) stats.takeNewErrors()
}

type ErrorValue = Extract<RedisValue, { kind: 'error' }>

/** The error as sent, after the `-`. */
function errorText({ code, message }: ErrorValue): string {
  return code ? `${code} ${message}` : message
}

/**
 * Whether a script's error is one `redis.call` gave it, bare or as it aborted
 * the script (` script: <sha>, on @user_script:1.`). Redis marks the error
 * table instead (`ignore_error_stats_update`), so an `error_reply` a script
 * makes with the very same text would count there and does not here.
 */
function passedOn(text: string, scriptErrors: ReadonlySet<string>): boolean {
  if (scriptErrors.has(text)) return true
  const end = text.lastIndexOf(' script: ')
  return end !== -1 && scriptErrors.has(text.slice(0, end))
}

/**
 * The errors in a reply: some commands send one inside an array (HPERSIST).
 * Random picks hold none, and reading `items` would build them all (#706).
 */
function errorsIn(value: RedisValue, nested: boolean): ErrorValue[] {
  if (value.kind === 'error') return [value]
  if (!nested) return []
  switch (value.kind) {
    case 'array':
      if (value.picks) return []
      return value.items.flatMap(item => errorsIn(item, true))
    case 'set':
      return value.items.flatMap(item => errorsIn(item, true))
    case 'map':
      return value.entries.flatMap(entry =>
        entry.flatMap(v => errorsIn(v, true)),
      )
    default:
      return []
  }
}

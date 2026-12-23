import type { CommandPlan } from './command-definition'
import type { CommandDispatch } from './execution-policies'
import type { ParkHandler, RedisExecutionContext } from './redis-context'
import type { RedisResult } from './redis-result'
import { dropsReply } from './client-reply'
import { encodeRedisResult, type RespVersion } from './resp-encoder'
import type { ClusterSlotStatsCaller } from '../state/cluster-slot-stats'

/** EXEC counts the MULTI that opened it: `*1\r\n$5\r\nmulti\r\n`. */
const MULTI_REQUEST_BYTES = 15

/** Follows one command for CLUSTER SLOT-STATS; see {@link accountSlotStats}. */
export interface SlotStatsAccount {
  /** The policies let the command run: it is called now. */
  called(): void
  /** `park`, minus the time parked, and noting how the wait ended. */
  watchPark(park: ParkHandler): ParkHandler
  /** The command is done, run or refused. */
  finish(result: RedisResult): void
}

/**
 * Account a command on Valkey's per-slot counters (`cluster_slot_stats.c`),
 * or `undefined` when nothing is counted.
 *
 * - A client's command counts its request for its slot, also when it is queued,
 *   redirected or refused after routing, and its time and reply once it runs.
 *   One whose block timed out counts neither request nor reply.
 * - EXEC counts for its queue's slot. After each queued command
 *   (`afterCommand`) the reply built so far is counted, then once more as EXEC
 *   ends, so a transaction's bytes out are more than its reply's.
 * - A script's command counts its reply for its own slot, and the script then
 *   counts for that slot, or for none when it may cross slots
 *   (`clusterSlotStatsInvalidateSlotIfApplicable`).
 *
 * Not counted: the replication stream, in or out, and the invalidations a
 * client gets for its own write. An inline request counts as its RESP form.
 * Replies count whole, as from Valkey 8.1: 8.0 leaves out the header of one
 * whose length it fills in at the end (SMEMBERS, ZRANGEBYSCORE, XRANGE, XREAD,
 * a script's table; `setDeferredReply`, valkey@8.0.0 networking.c:801).
 */
export function accountSlotStats(
  plan: CommandPlan,
  ctx: RedisExecutionContext,
  dispatch: CommandDispatch,
): SlotStatsAccount | undefined {
  const { server } = ctx
  if (!server.slotStats.enabled || !server.clusterEnabled) {
    return undefined
  }
  if (ctx.inScript) {
    return scriptCommand(ctx, dispatch)
  }
  return ctx.transactionReplay
    ? queuedCommand(ctx)
    : clientCommand(plan, ctx, dispatch)
}

function clientCommand(
  plan: CommandPlan,
  ctx: RedisExecutionContext,
  dispatch: CommandDispatch,
): SlotStatsAccount {
  const { slotStats } = ctx.server
  const caller: ClusterSlotStatsCaller = { slot: -1, bytesOut: 0 }
  let ran = false
  let timedOut = false
  let resumedAt = 0
  let busyMs = 0

  return {
    called() {
      ran = true
      caller.slot = dispatch.slot ?? -1
      slotStats.caller = caller
      resumedAt = performance.now()
    },
    watchPark(park) {
      return async request => {
        busyMs += performance.now() - resumedAt
        try {
          const woken = await park(request)
          // CLIENT UNBLOCK takes the command off the list as it wakes it.
          timedOut =
            woken === null || ctx.session.attributes.blockedCommands.size === 0
          return woken
        } finally {
          resumedAt = performance.now()
        }
      }
    },
    finish(result) {
      if (!ran) {
        slotStats.add(dispatch.slot ?? -1, {
          networkBytesIn: requestBytes(plan),
        })
        return
      }
      if (slotStats.caller === caller) {
        slotStats.caller = undefined
      }
      busyMs += performance.now() - resumedAt
      const counted = !timedOut
      slotStats.add(caller.slot, {
        cpuUsec: Math.ceil(busyMs * 1000),
        networkBytesIn: counted ? requestBytes(plan) : 0,
        networkBytesOut:
          counted && !dropsReply(ctx.session)
            ? replyBytes(result, ctx, ctx.session.protocolVersion)
            : 0,
      })
    },
  }
}

function queuedCommand(ctx: RedisExecutionContext): SlotStatsAccount {
  const { slotStats } = ctx.server
  return {
    called() {},
    watchPark: park => park,
    finish(result) {
      const { caller } = slotStats
      if (!caller || dropsReply(ctx.session)) {
        return
      }
      if (caller.bytesOut === 0) {
        caller.bytesOut = `*${ctx.session.queuedCommandCount}\r\n`.length
      }
      caller.bytesOut += replyBytes(result, ctx, ctx.session.protocolVersion)
      slotStats.add(caller.slot, { networkBytesOut: caller.bytesOut })
    },
  }
}

function scriptCommand(
  ctx: RedisExecutionContext,
  dispatch: CommandDispatch,
): SlotStatsAccount {
  const { slotStats } = ctx.server
  let ran = false
  return {
    called() {
      ran = true
    },
    watchPark: park => park,
    finish(result) {
      // Refused ahead of the call, the script keeps the slot it had.
      if (!ran) {
        return
      }
      const slot = dispatch.slot ?? -1
      slotStats.add(slot, { networkBytesOut: replyBytes(result, ctx, 2) })
      if (slotStats.caller) {
        slotStats.caller.slot = ctx.scriptSlot ? slot : -1
      }
    },
  }
}

/** The request as RESP (`c->net_input_bytes_curr_cmd`). */
function requestBytes({
  definition,
  rawCommand,
  rawArgs,
}: CommandPlan): number {
  const args = [rawCommand, ...rawArgs]
  return args.reduce(
    (bytes, { length }) => bytes + `$${length}\r\n`.length + length + 2,
    `*${args.length}\r\n`.length +
      (definition.name === 'exec' ? MULTI_REQUEST_BYTES : 0),
  )
}

function replyBytes(
  result: RedisResult,
  ctx: RedisExecutionContext,
  version: RespVersion,
): number {
  if (result.options?.omitReply) {
    return 0
  }
  return encodeRedisResult(result, { version, profile: ctx.server.profile })
    .length
}

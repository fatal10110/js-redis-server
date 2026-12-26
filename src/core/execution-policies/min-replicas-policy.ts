import type { ExecutionPolicy } from './index'
import type { CommandPlan } from '../command-definition'
import type { RedisExecutionContext } from '../redis-context'
import { errors } from '../redis-error'
import { isWriteCommand } from '../write-command'
import { refuseCommand } from './auth-policy'
import { emptiedQueue } from './emptied-queue'

/**
 * `min-replicas-to-write`: refuses a client's write while the server has fewer
 * good replicas (`processCommand`, redis@7.2.4:src/server.c:4048-4053). An EXEC
 * whose queue has a write is one. The commands EXEC runs are not checked again,
 * and a script's own are checked by the Lua runtime, before they are routed
 * (`scriptVerifyWriteCommandAllow`).
 */
export function createMinReplicasPolicy(): ExecutionPolicy {
  return {
    name: 'min-replicas',
    rejectsBeforeCall: true,
    beforeExecute(plan, ctx) {
      if (!isRefused(plan, ctx)) return
      return refuseCommand(plan.definition, errors.notEnoughReplicas(), ctx)
    },
    refuseRerun(plan, ctx) {
      return isRefused(plan, ctx) ? errors.notEnoughReplicas() : undefined
    },
  }
}

function isRefused(plan: CommandPlan, ctx: RedisExecutionContext): boolean {
  if (
    ctx.inScript ||
    ctx.transactionReplay ||
    ctx.server.hasEnoughGoodReplicas()
  ) {
    return false
  }
  if (plan.definition.name === 'exec') {
    return ctx.session.hasQueuedWrite && !emptiedQueue(ctx)
  }
  return isWriteCommand(plan, ctx.server)
}

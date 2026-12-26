import type { ExecutionPolicy } from './index'
import { RedisResult } from '../redis-result'
import { RedisValue } from '../redis-value'
import { isWriteCommand } from '../write-command'
import { stopsQueueing } from './emptied-queue'

export function createTransactionPolicy(): ExecutionPolicy {
  return {
    name: 'transaction',
    beforeExecute(plan, ctx) {
      if (ctx.session.mode !== 'transaction') {
        return
      }

      if (plan.definition.flags.includes('transaction')) {
        return
      }

      const write = !stopsQueueing(ctx) && isWriteCommand(plan, ctx.server)
      ctx.session.queueTransaction(plan, write)
      return RedisResult.create(RedisValue.simpleString('QUEUED'))
    },
  }
}

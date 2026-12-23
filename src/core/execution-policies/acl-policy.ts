import type { ExecutionPolicy } from './index'
import { refuseCommand } from './auth-policy'
import { logAclDenial } from '../acl-audit'
import { aclDenial, noPermAtExecError } from '../acl-check'
import { errors } from '../redis-error'
import { RedisResult } from '../redis-result'

/**
 * Refuses with `-NOPERM` what the connection's user is not allowed to run
 * (`ACL SETUSER`): a command, a key or a channel. EXEC checks every queued
 * command again, as an earlier one may have changed the rules
 * (redis@7.2.4:src/multi.c:202-228), and a command that waited is checked
 * again too: {@link ExecutionPolicy.refuseRerun}. A script's commands are
 * checked by the Lua runtime, which words the refusal its own way. Every
 * refusal goes in `ACL LOG`.
 */
export function createAclPolicy(): ExecutionPolicy {
  return {
    name: 'acl',
    rejectsBeforeCall: true,
    beforeExecute(plan, ctx) {
      if (ctx.inScript) {
        return
      }

      const profile = ctx.executor.profile
      const denial = aclDenial(ctx.session.user, plan, profile)
      if (!denial) {
        return
      }
      logAclDenial(denial, ctx)
      if (ctx.transactionReplay) {
        return RedisResult.fromError(noPermAtExecError(denial))
      }
      return refuseCommand(plan.definition, errors.noPerm(denial, profile), ctx)
    },
    refuseRerun(plan, ctx, peek) {
      const { profile } = ctx.executor
      const denial = aclDenial(ctx.session.user, plan, profile)
      if (!denial) {
        return
      }
      if (!peek) {
        logAclDenial(denial, ctx)
      }
      return errors.noPerm(denial, profile)
    },
  }
}

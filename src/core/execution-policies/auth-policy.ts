import type { ExecutionPolicy } from './index'
import type { CommandDefinition } from '../command-definition'
import type { RedisExecutionContext } from '../redis-context'
import { isNoAuthCommand } from '../acl-check'
import {
  ExecCommandAbortError,
  NoAuthError,
  type RedisCommandError,
} from '../redis-error'
import { RedisResult } from '../redis-result'

/**
 * Refuses a connection that still has to authenticate: when the default user
 * has a password (`requirepass`, `ACL SETUSER default >pw`) or is off, every
 * command but the {@link isNoAuthCommand} ones, PING included, is
 * short-circuited with `-NOAUTH Authentication required.`.
 *
 * Valkey 9.0 checks this before the command lookup's own errors, so there an
 * unknown command or a wrong arity is NOAUTH too
 * (`auth.before-command-lookup`).
 */
export function createAuthPolicy(): ExecutionPolicy {
  return {
    name: 'auth',
    rejectsBeforeCall: true,
    onLookupError(definition, ctx) {
      if (ctx.executor.profile.has('auth.before-command-lookup')) {
        return refuseUnauthenticated(definition, ctx)
      }
    },
    beforeExecute(plan, ctx) {
      return refuseUnauthenticated(plan.definition, ctx)
    },
  }
}

function refuseUnauthenticated(
  definition: CommandDefinition<unknown> | undefined,
  ctx: RedisExecutionContext,
): RedisResult | undefined {
  if (ctx.session.isAuthenticated || !ctx.server.acl.authRequired) {
    return
  }

  if (definition && isNoAuthCommand(definition.name, ctx.executor.profile)) {
    return
  }

  return refuseCommand(definition, new NoAuthError(), ctx)
}

/** Refuse a command before it runs, as Redis's `rejectCommand` does. */
export function refuseCommand(
  definition: CommandDefinition<unknown> | undefined,
  refusal: RedisCommandError,
  ctx: RedisExecutionContext,
): RedisResult {
  if (definition?.name !== 'exec') {
    return RedisResult.fromError(refusal)
  }
  // A refused EXEC aborts the transaction, even without MULTI, and names the
  // reason with its code (rejectCommand, redis@7.0.15:src/server.c:3557-3566).
  ctx.session.discardTransaction()
  return RedisResult.fromError(
    new ExecCommandAbortError(`${refusal.code} ${refusal.message}`),
  )
}

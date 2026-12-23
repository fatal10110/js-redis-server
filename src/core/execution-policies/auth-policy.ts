import type { ExecutionPolicy } from './index'
import type { CommandDefinition } from '../command-definition'
import type { RedisExecutionContext } from '../redis-context'
import { ExecCommandAbortError, NoAuthError } from '../redis-error'
import { RedisResult } from '../redis-result'

/**
 * Commands a client may issue before authenticating on a password-protected
 * server. Mirrors Redis' `no-auth` command flag: AUTH/HELLO let the client
 * authenticate, RESET clears connection state (from 7.0, `reset.no-auth`: 6.2
 * refuses it too), QUIT closes the connection.
 * Everything else (including PING) is rejected with NOAUTH until the client
 * authenticates.
 */
const NO_AUTH_COMMANDS = new Set(['auth', 'hello', 'reset', 'quit'])

/**
 * Enforces `requirepass`: when the server is password-protected and the session
 * has not yet authenticated, every command outside {@link NO_AUTH_COMMANDS} is
 * short-circuited with `-NOAUTH Authentication required.`. When no password is
 * configured the policy is a no-op, so the default `nopass` user can run
 * anything.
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
  if (!ctx.server.requirepass || ctx.session.isAuthenticated) {
    return
  }

  if (
    definition &&
    NO_AUTH_COMMANDS.has(definition.name) &&
    (definition.name !== 'reset' || ctx.executor.profile.has('reset.no-auth'))
  ) {
    return
  }

  const refusal = new NoAuthError()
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

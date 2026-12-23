import type { ExecutionPolicy } from './index'
import { RedisCommandError } from '../redis-error'
import type { RedisExecutionContext } from '../redis-context'
import { RedisResult } from '../redis-result'

/**
 * Refuses DEBUG unless the server was started with `enable-debug-command`
 * (`command.protected-debug`; the check of the `protected` command flag in
 * `processCommand`, redis@7.2.4:src/server.c:3878-3889). It comes right after
 * the arity's, so it applies in MULTI, which it dirties, and in the subscribed
 * context alike.
 */
export function createProtectedCommandPolicy(): ExecutionPolicy {
  return {
    name: 'protected-command',
    rejectsBeforeCall: true,
    beforeExecute(plan, ctx) {
      if (
        plan.definition.name !== 'debug' ||
        !ctx.executor.profile.has('command.protected-debug') ||
        debugAllowed(ctx)
      ) {
        return
      }

      return RedisResult.fromError(
        new RedisCommandError(
          'DEBUG command not allowed. If the enable-debug-command option is set to "local", you can run it from a local connection, otherwise you need to set this option in the configuration file, and then restart the server.',
        ),
      )
    },
  }
}

/** `allowProtectedAction()`. */
function debugAllowed({ server, session }: RedisExecutionContext): boolean {
  if (server.enableDebugCommand !== 'local') {
    return server.enableDebugCommand === 'yes'
  }
  // A client without an address runs in this process.
  const address = session.clientAddress
  return address === undefined || /^(?:127\.0\.0\.1|\[::1\]):/.test(address)
}

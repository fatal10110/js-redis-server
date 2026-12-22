import { inspect } from 'node:util'
import type { RedisExecutionContext } from './redis-context'
import { RedisResult } from './redis-result'

/**
 * The reply to a command that threw something other than a
 * `RedisCommandError`: a bug in this server, so no real Redis reply exists for
 * it. The same text answers it standalone, in EXEC and in a script (#717).
 */
export function internalErrorReply(err: unknown): RedisResult {
  return RedisResult.error(`internal server error: ${describe(err)}`, 'ERR')
}

/**
 * Logs an unexpected exception and returns its reply. A command aborted
 * because its client went away is not a bug and has no one to answer, so that
 * error is rethrown.
 */
export function handleInternalError(
  err: unknown,
  ctx: Pick<RedisExecutionContext, 'session' | 'signal'>,
): RedisResult {
  if (
    ctx.signal.aborted ||
    (err instanceof Error && err.name === 'AbortError')
  ) {
    throw err
  }

  ctx.session.logInternalError(err)
  return internalErrorReply(err)
}

/** Anything can be thrown, `undefined` included. */
function describe(err: unknown): string {
  if (err instanceof Error) {
    return err.message || err.name
  }
  return typeof err === 'string' ? err : inspect(err)
}

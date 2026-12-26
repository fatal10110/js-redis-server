import type { RedisExecutionContext } from '../redis-context'

/**
 * Whether the transaction's queue is empty although commands were queued:
 * Valkey 8.0 drops them when it refuses a command or a WATCHed key is touched
 * (`resetClientMultiState` in `flagTransaction` and `touchWatchedKey`). A
 * watched key past its deadline but not removed yet has touched nothing.
 */
export function emptiedQueue({
  session,
  executor,
}: RedisExecutionContext): boolean {
  return (
    (session.isTransactionDirty() || session.isWatchDirty()) &&
    executor.profile.has('transaction.refusal-empties-queue')
  )
}

/**
 * `queueMultiCommand` answers +QUEUED but leaves the command, and its flags,
 * out of a transaction EXEC will abort anyway: one with a refused command,
 * and from 7.0 one whose WATCHed key was touched (multi.c).
 */
export function stopsQueueing({
  session,
  executor,
}: RedisExecutionContext): boolean {
  return (
    session.isTransactionDirty() ||
    (session.isWatchDirty() &&
      executor.profile.has('transaction.watch-dirty-stops-queue'))
  )
}

import type { CommandDefinition, CommandPlan } from '../command-definition'
import type { RedisExecutionContext } from '../redis-context'
import type { RedisCommandError } from '../redis-error'
import type { RedisResult } from '../redis-result'

export type PolicyResult = RedisResult | void

/** What a policy tells the executor about a command it lets run. */
export type CommandDispatch = {
  /** CLIENT PAUSE held the command back before it ran. */
  postponed?: boolean
  /**
   * On a cluster node, the slot the command counts for in CLUSTER SLOT-STATS:
   * its keys', when they share one, or for EXEC its queue's. Set even when the
   * command is then redirected, and only while the slots are counted.
   */
  slot?: number
}

export interface ExecutionPolicy {
  readonly name: string

  /**
   * Set when every short-circuit of this policy is one of the rejections real
   * Redis makes in `processCommand`, before `call()`: such a command never
   * runs, so MONITOR never sees it (NOAUTH, the subscribed-context refusal, a
   * MONITOR connection's keyspace refusal). EXEC is the exception: MONITOR
   * shows a refused one.
   */
  readonly rejectsBeforeCall?: boolean

  /**
   * Runs when the command lookup refuses a client's command (unknown command
   * or subcommand, wrong arity), so there is no plan for `beforeExecute`: a
   * policy whose check real Redis makes ahead of the lookup's returns its own
   * refusal to answer instead. `definition` is `undefined` for an unknown
   * command.
   */
  onLookupError?(
    definition: CommandDefinition<unknown> | undefined,
    ctx: RedisExecutionContext,
  ): PolicyResult

  /**
   * Runs before the command's own `execute`. Returning a {@link RedisResult}
   * short-circuits execution (queue / redirect / reject); returning nothing
   * lets the next policy — and ultimately the command — run.
   *
   * May be async, but only on the network path: the synchronous Lua path
   * (`redis.call`) rejects a promise here with a `RedisCommandError`.
   */
  beforeExecute?(
    plan: CommandPlan,
    ctx: RedisExecutionContext,
    dispatch: CommandDispatch,
  ): PolicyResult | Promise<PolicyResult>

  /**
   * Runs when the server processes a waiting command again: one CLIENT PAUSE
   * held back, or, from 7.2, a blocked one that a ready key woke
   * (`blocking.reexecute-on-wake`). The error of a check that refuses it now,
   * which the command then gets instead of running. With `peek` the caller
   * only asks: the refusal is not recorded (`ACL LOG`).
   */
  refuseRerun?(
    plan: CommandPlan,
    ctx: RedisExecutionContext,
    peek?: boolean,
  ): RedisCommandError | undefined

  /**
   * Runs when {@link refuseRerun} of any policy refused the command, except on
   * a `peek`: a policy that noted the command in `beforeExecute` forgets it.
   */
  onRerunRefused?(plan: CommandPlan, ctx: RedisExecutionContext): void
}

export { createTransactionPolicy } from './transaction-policy'
export { createAuthPolicy } from './auth-policy'
export { createAclPolicy } from './acl-policy'
export { createProtectedCommandPolicy } from './protected-command-policy'
export { createNoMultiPolicy } from './no-multi-policy'
export { createMinReplicasPolicy } from './min-replicas-policy'
export { createSubscribedModePolicy } from './subscribed-policy'
export { createMonitorClientPolicy } from './monitor-client-policy'
export { createClientPausePolicy } from './client-pause-policy'
export {
  createClusterCommandPolicy,
  createClusterPolicy,
} from './cluster-policy'

import { setTimeout as sleep } from 'node:timers/promises'
import { asciiLowerCase } from './core/ascii-case'
import type { CommandExecutor } from './core/command-executor'
import { containerSubcommandExists } from './core/compatibility/subcommand-gates'
import type { ExecutionPolicy } from './core/execution-policies'
import { refuseCommand } from './core/execution-policies/auth-policy'
import { RedisCommandError } from './core/redis-error'

/** `setTimeout` takes at most a signed 32-bit delay. */
const MAX_DELAY_MS = 2 ** 31 - 1

/** A command by its registered name, or one subcommand of a container. */
type CommandMatch = { command: string; subcommand?: string }

type Failure = CommandMatch & { error: RedisCommandError }

type Delay = CommandMatch & { ms: number; cleared: AbortController }

/**
 * The failures and delays a test injects through a `RedisMock`. The executor,
 * which every node of a cluster shares, knows of them only while there are any.
 */
export class MockFaults {
  private failures: readonly Failure[] = []
  private delays: readonly Delay[] = []
  private removePolicy: (() => void) | undefined

  constructor(private readonly executor: CommandExecutor) {}

  /** See `RedisMock.failNext`. */
  failNext(command: string, error: string): void {
    const match = this.parseCommand(command)
    this.setFailures([...this.failures, { ...match, error: parseError(error) }])
  }

  /** See `RedisMock.delay`. */
  delay(command: string, ms: number): void {
    const match = this.parseCommand(command)
    if (!Number.isInteger(ms) || ms < 0 || ms > MAX_DELAY_MS) {
      throw new Error(`Invalid delay ${ms}`)
    }

    const isSame = (delay: Delay) =>
      delay.command === match.command && delay.subcommand === match.subcommand
    const others = this.delays.filter(delay => !isSame(delay))
    const replaced = this.delays.find(isSame)
    this.setDelays(
      ms === 0
        ? others
        : [...others, { ...match, ms, cleared: new AbortController() }],
    )
    replaced?.cleared.abort()
  }

  /** Forget every failure and delay; replies held back are sent now. */
  clear(): void {
    const { delays } = this
    this.setFailures([])
    this.setDelays([])
    for (const { cleared } of delays) cleared.abort()
  }

  private setFailures(failures: readonly Failure[]): void {
    this.failures = failures
    if (failures.length === 0) {
      this.removePolicy?.()
      this.removePolicy = undefined
    } else {
      // Where processCommand refuses with LOADING and BUSY: behind the checks
      // for NOAUTH, NOPERM and MOVED, ahead of CLIENT PAUSE and MULTI's queue.
      this.removePolicy ??= this.executor.insertPolicy(
        this.failurePolicy,
        'client-pause',
      )
    }
  }

  private setDelays(delays: readonly Delay[]): void {
    this.delays = delays
    this.executor.holdReply = delays.length === 0 ? undefined : this.holdReply
  }

  private readonly failurePolicy: ExecutionPolicy = {
    name: 'mock-failure',
    rejectsBeforeCall: true,
    beforeExecute: ({ definition, rawArgs }, ctx) => {
      const failure = this.failures.find(candidate =>
        matches(candidate, definition.name, rawArgs),
      )
      if (!failure) return
      this.setFailures(this.failures.filter(other => other !== failure))
      return refuseCommand(definition, failure.error, ctx)
    },
  }

  private readonly holdReply: CommandExecutor['holdReply'] = (
    rawCommand,
    rawArgs,
    signal,
  ) => {
    const name = asciiLowerCase(rawCommand.toString())
    const found = this.delays.filter(delay => matches(delay, name, rawArgs))
    const delay = found.find(({ subcommand }) => subcommand) ?? found[0]
    if (!delay) return undefined
    return sleep(delay.ms, undefined, {
      signal: AbortSignal.any([signal, delay.cleared.signal]),
    }).catch(() => {}) // Aborted: the reply is due now.
  }

  private parseCommand(name: string): CommandMatch {
    const [container, subcommand] = asciiLowerCase(name).split(/\|(.*)/s)
    const command = this.executor.getCommandDefinition(container)?.name
    if (
      command === undefined ||
      (subcommand !== undefined && !this.hasSubcommand(command, subcommand))
    ) {
      throw new Error(`Unknown command '${name}'`)
    }
    return { command, subcommand }
  }

  /** 6.2 has no table of subcommands, so there any name passes. */
  private hasSubcommand(container: string, subcommand: string): boolean {
    const { profile } = this.executor
    const exists = containerSubcommandExists(container, subcommand, profile)
    return profile.has('error.unknown-subcommand-dispatch-timing')
      ? exists === true
      : exists !== undefined
  }
}

function matches(
  { command, subcommand }: CommandMatch,
  name: string,
  rawArgs: readonly Buffer[],
): boolean {
  return (
    command === name &&
    (subcommand === undefined ||
      (rawArgs.length > 0 &&
        asciiLowerCase(rawArgs[0].toString('latin1')) === subcommand))
  )
}

/** `CODE message`, or a message alone, which gets the code `ERR`. */
function parseError(error: string): RedisCommandError {
  if (!error) {
    throw new Error('Invalid error: it is empty')
  }
  const [, code, message] = /^([A-Z][A-Z0-9_]+) (.+)$/s.exec(error) ?? []
  return code === undefined
    ? new RedisCommandError(error)
    : new RedisCommandError(message, code)
}

import {
  MAX_TIMER_DELAY_MS,
  type RedisClientSession,
  type RedisExecutionContext,
  type UnblockReason,
  type UnblockableCommand,
} from '../core/redis-context'
import type { CompatibilityProfile } from '../core/compatibility/profile'
import { INT64_MAX } from '../core/int64'
import { openSlotsNode } from '../core/open-slots'
import {
  type BinaryFloat,
  longDoubleTimesThousand,
  parseLongDoubleMagnitude,
} from '../core/long-double-token'
import {
  RedisClusterDownError,
  type RedisCommandError,
  RedisMovedError,
  errors,
} from '../core/redis-error'
import type { RedisDataValue } from '../state/data-types'
import type { OriginClient } from '../state/database'
import type { RedisMutationEvent } from '../state/mutation-events'
import type { RedisServerState } from '../state/server-state'
import { parseInt64Token } from './helpers'

/**
 * CLIENT UNBLOCK: end the wait of a client blocked on keys, `false` when it is
 * not. A client CLIENT PAUSE holds back is not blocked on keys, so it is left
 * alone, as on Valkey 9.0 (blockedClientMayTimeout, valkey@9.0.0
 * blocked.c:258); redis 6.2.14 - 8.0.0 and valkey 8.0.0 crash there.
 */
export function unblockClient(
  session: RedisClientSession,
  reason: UnblockReason,
): boolean {
  const commands = [...session.attributes.blockedCommands]
  for (const command of commands) command.unblock(reason)
  return commands.length > 0
}

/**
 * A cluster node's clients blocked on a key whose slot it no longer serves
 * are answered MOVED, or CLUSTERDOWN when no node does, and all of them
 * CLUSTERDOWN once the cluster is down (`clusterRedirectBlockedClientIfNeeded`,
 * redis@7.0.15 cluster.c:6918, valkey@9.0.0 cluster.c:1349). A replica serves
 * the read of a READONLY client for its master's slots; it has others only
 * just after a failover, from when it was the master.
 */
export function redirectBlockedClients(server: RedisServerState): void {
  const { clusterNode: node, clusterTopology: topology } = server
  if (!node) return

  for (const session of server.getConnectedClients()) {
    for (const command of [...session.attributes.blockedCommands]) {
      if (command.keys.length === 0) continue
      if (!server.clusterState.ok) {
        command.unblock(errors.clusterDown())
        continue
      }
      const slot = topology.calculateSlot(command.keys[0])
      const owner = topology.getSlotOwner(slot)
      const serves =
        node.role === 'master'
          ? owner?.id === node.id
          : command.reads &&
            session.clusterReadOnly &&
            topology.nodeCanServeReadonlySlot(node.id, slot)
      if (
        serves ||
        topology.importingSource(openSlotsNode(node, session, server), slot)
      ) {
        continue
      }
      command.unblock(
        owner
          ? new RedisMovedError(slot, owner.host, owner.port)
          : new RedisClusterDownError(),
      )
    }
  }
}

/**
 * End the wait of every blocked client, and its connection: the server becomes
 * the replica of another (`disconnectAllBlockedClients`, redis@7.2.4
 * blocked.c:271). A client CLIENT PAUSE holds back is not blocked.
 */
export function disconnectBlockedClients(server: RedisServerState): void {
  for (const session of server.getConnectedClients()) {
    for (const command of [...session.attributes.blockedCommands]) {
      command.unblock(errors.instanceStateChanged())
    }
  }
}

/** A command inside {@link blockOnKeys}, as the ready keys see it. */
type BlockedCommand = UnblockableCommand & {
  /** Try to serve the command now that `key` is ready, signalled by `client`. */
  serve(key: Buffer, client: OriginClient | undefined): void
}

/**
 * Real Redis' `server.ready_keys`: the keys signalled since the blocked
 * clients were last served, in the order they first were, each with the
 * commands it woke in the order they blocked.
 *
 * Serving goes key by key, and client by client within a key
 * (`handleClientsBlockedOnKeys`), not client by client over all its keys: a
 * client that blocked first on `k1` gets its element even if a later one,
 * blocked on `k2` and `k1`, was woken before it by `k2`.
 *
 * Whether a key is there is asked for the client whose command signalled the
 * first of them, `server.current_client` until all are served
 * (`handleClientsBlockedOnKey`, valkey@9.0.0 blocked.c:640); in import mode it
 * may differ from what the blocked client sees.
 */
export class ReadyKeys {
  private readonly keys = new Map<
    string,
    { key: Buffer; commands: Set<BlockedCommand> }
  >()
  private client: OriginClient | undefined
  private serving = false

  /** `client` is the one whose command made the key ready, if any did. */
  add(
    id: string,
    key: Buffer,
    command: BlockedCommand,
    client: OriginClient | undefined,
  ): void {
    if (!this.serving && this.keys.size === 0) this.client = client
    const ready = this.keys.get(id)
    if (ready) {
      ready.commands.add(command)
      return
    }
    this.keys.set(id, { key, commands: new Set([command]) })
  }

  /** Drop a command that is over, and the keys only it was woken by. */
  forget(command: BlockedCommand): void {
    for (const [id, { commands }] of this.keys) {
      if (commands.delete(command) && commands.size === 0) this.keys.delete(id)
    }
  }

  /**
   * Serve every command woken so far. Serving one can make another key ready
   * (BLMOVE's push), which is served in the next round.
   */
  serve(): void {
    this.serving = true
    try {
      while (this.keys.size > 0) {
        const round = Array.from(this.keys.values())
        this.keys.clear()
        for (const { key, commands } of round) {
          for (const command of commands) command.serve(key, this.client)
        }
      }
    } finally {
      this.serving = false
      this.client = undefined
    }
  }
}

function readyKeysOf(server: RedisServerState): ReadyKeys {
  server.readyKeys ??= new ReadyKeys()
  return server.readyKeys
}

/**
 * Serve the clients woken so far now, for a change that is no command's own
 * (`handleClientsBlockedOnKeys` from `beforeSleep`): what comes next in this
 * turn finds them answered.
 */
export function serveReadyKeys(server: RedisServerState): void {
  readyKeysOf(server).serve()
}

export type BlockOnKeysOptions<TResult> = {
  keys: readonly Buffer[]
  /** The command is no write (XREAD), so a replica may serve it. */
  reads?: boolean
  /**
   * Only a write, a SWAPDB or a `signalKeyReady` that leaves one of `keys`
   * holding this type wakes the waiter, as in real Redis: a key overwritten
   * with another type (`SET k foo` on a key a `BLPOP` waits on) keeps the
   * client blocked instead of waking it into a WRONGTYPE reply. The key must
   * still hold it when the waiter is served.
   *
   * Omit it to wake on any modified-key event (write, delete, expiry, flush,
   * ...) that `wakesOn` takes, and on any `signalKeyReady` or SWAPDB, on the
   * keys. `XREADGROUP` does, because real Redis unblocks it when its stream is
   * overwritten with another type (the re-run replies WRONGTYPE), deleted, or
   * loses its group (the re-run replies NOGROUP). A wake that changed nothing
   * relevant just re-parks.
   */
  type?: RedisDataValue['type']
  /**
   * Which modified-key events count, for a command whose real counterpart is
   * woken by some of them only (all, when omitted). It shows even when nothing
   * is ready: from 7.2 a woken command can be refused (`refuseRerun`).
   * `signalKeyReady` and SWAPDB always do.
   */
  wakesOn?: (event: RedisMutationEvent) => boolean
  /** `undefined` blocks forever. */
  timeoutMs: number | undefined
  /**
   * Re-run the command's non-blocking attempt on `from`; `null` means nothing
   * is ready yet and the command keeps waiting. Errors (e.g. WRONGTYPE from
   * another of the keys) propagate, the same as real Redis re-executing the
   * command.
   *
   * `from` is all of `keys` where a ready key makes real Redis re-execute the
   * command (7.2+, `blocking.reexecute-on-wake`), and only the ready key
   * before, when the client is served straight from it.
   */
  attempt: (from: readonly Buffer[]) => TResult | null
}

/**
 * Park a blocking command (BLPOP, BLMOVE, BZMPOP, XREAD BLOCK, ...) until
 * `attempt` yields a result or the timeout expires (`null`).
 *
 * The key subscriptions are taken once and kept until the command finishes, so
 * a wake that finds nothing ready (another waiter won, or the value was
 * deleted in the same transaction) re-parks the command at its original place
 * in each key's listener list. Real Redis likewise keeps a blocked client's
 * position; re-subscribing would move it behind every later waiter.
 *
 * The wake is reported synchronously through `onWake`, so a turn-aware park
 * handler queues the command's resume the moment the write happens — ahead of
 * any command queued after it. The first waiter to resume serves all of them
 * ({@link ReadyKeys}); the others find their outcome when their turn comes.
 */
export async function blockOnKeys<TResult>(
  ctx: RedisExecutionContext,
  options: BlockOnKeysOptions<TResult>,
): Promise<TResult | null> {
  const { keys, type, wakesOn, timeoutMs, attempt } = options
  const { clock } = ctx.server
  const deadline =
    timeoutMs === undefined ? undefined : clock.waitTime() + timeoutMs
  const db = ctx.db
  const reexecutes = ctx.server.profile.has('blocking.reexecute-on-wake')
  const readyKeys = readyKeysOf(ctx.server)
  const { blockedCommands } = ctx.session.attributes
  // `null` is the timeout.
  const outcomes: Array<{ result: TResult | null } | { error: unknown }> = []
  // Real Redis takes the client out of the blocked state before it processes
  // the command again (unblockClientOnKey, redis@7.2.4:src/blocked.c:650), so
  // ACL LOG quotes it unblocked. Only for the check: the command counts as
  // blocked here until it resumes.
  const refusalUnblocked = () => {
    blockedCommands.delete(command)
    try {
      return ctx.refuseRerun?.()
    } finally {
      blockedCommands.add(command)
    }
  }
  const command: BlockedCommand = {
    keys,
    reads: options.reads,
    serve(key, client) {
      // Woken, then killed: a client that is gone takes nothing.
      if (outcomes.length > 0 || ctx.signal.aborted) return
      if (type !== undefined && db.seenBy(client).getType(key) !== type) return
      const refusal = reexecutes ? refusalUnblocked() : undefined
      if (refusal) {
        outcomes.push({ error: refusal })
        return
      }
      try {
        const result = attempt(reexecutes ? keys : [key])
        if (result !== null) outcomes.push({ result })
      } catch (error) {
        // Whoever serves the ready keys may be another client: the error is
        // this command's reply.
        outcomes.push({ error })
      }
    },
    unblock(reason) {
      // Out of the blocked state at once, not when the command resumes: the
      // rest of an EXEC must not see the client as blocked.
      blockedCommands.delete(command)
      outcomes.push(
        reason === 'timeout'
          ? { result: null }
          : { error: unblockError(reason) },
      )
      wake?.()
    },
  }

  // Armed only while parked: a command signalled while it is resuming is
  // served by the round under way.
  let wake: (() => void) | undefined
  const unsubs = keys.flatMap(key => {
    const id = `${db.id}:${key.toString('hex')}`
    const signal = (client: OriginClient | undefined) => {
      readyKeys.add(id, key, command, client)
      wake?.()
    }
    if (type !== undefined) {
      return [
        db.subscribeKeyReady(key, signal),
        // `valueType`, never `value`: reading that clones the whole value.
        db.subscribeKey(key, event => {
          if (event.type !== 'write' || event.valueType !== type) return
          if (!wakesOn || wakesOn(event)) signal(event.client)
        }),
        db.subscribeKeySwap(key, swap => {
          if (swap.valueType === type) signal(swap.client)
        }),
      ]
    }
    return [
      db.subscribeKey(key, event => {
        if (!wakesOn || wakesOn(event)) signal(event.client)
      }),
      db.subscribeKeyReady(key, signal),
      db.subscribeKeySwap(key, swap => signal(swap.client)),
    ]
  })

  // Blocked from here until the command finishes: a wake that finds nothing
  // ready re-parks without the client ever leaving the blocked state, and
  // the flag is cleared before the reply is written.
  // A client sends one command at a time, so there is one in practice; it is
  // a set so nesting can never clear the flag early.
  blockedCommands.add(command)
  let parked = false
  try {
    while (true) {
      const remaining =
        deadline === undefined
          ? undefined
          : Math.max(0, deadline - clock.waitTime())
      // It parks at least once, however late it is by now: real Redis looks at
      // the timeout of a client that is blocked already, and the accounting
      // tells by the park that the command blocked (#946).
      if (remaining === 0 && parked) return null
      parked = true
      // A longer wait is parked in timer-sized steps (Node fires a longer
      // delay at once).
      const parkMs =
        remaining === undefined
          ? undefined
          : Math.min(remaining, MAX_TIMER_DELAY_MS)

      const wakeListeners: Array<() => void> = []
      const waitFor = new Promise<true>(resolve => {
        wake = () => {
          wake = undefined
          resolve(true)
          for (const listener of wakeListeners) listener()
        }
      })

      const parkedAt = clock.waitTime()
      let woken: true | null
      try {
        woken = await ctx.park({
          waitFor,
          onWake: listener => {
            wakeListeners.push(listener)
          },
          timeoutMs: parkMs,
          signal: ctx.signal,
        })
      } finally {
        wake = undefined
      }

      if (woken !== null) readyKeys.serve()
      const [outcome] = outcomes
      if (outcome) {
        if ('error' in outcome) throw outcome.error
        return outcome.result
      }

      if (woken === null) {
        if (parkMs === remaining) return null
        // A park that gave up long before its step (the non-blocking park
        // of MULTI / EXEC) is a timeout too: parking again would spin.
        if (parkMs !== undefined && clock.waitTime() - parkedAt < parkMs / 2) {
          return null
        }
      }
    }
  } finally {
    blockedCommands.delete(command)
    readyKeys.forget(command)
    for (const unsub of unsubs) {
      try {
        unsub()
      } catch {
        // ignore errors from individual unsubscribers so all are attempted
      }
    }
  }
}

/**
 * A blocking command's wait once its non-blocking attempt found nothing:
 * {@link blockOnKeys}, then `timedOut()` for its timeout reply.
 *
 * A command called from a script cannot block (real Redis sets
 * `CLIENT_DENY_BLOCKING` on the script client), so there it answers
 * `timedOut()` at once, even with timeout 0, as if the timeout had expired
 * (#500). Which blocking commands a script may call at all is the command
 * table's `noscript` flag: from 7.2 every one of them, before that only
 * BLMPOP and BZMPOP. The reply is synchronous, because `redis.call` runs
 * through `executePlanSync`, which refuses a promise.
 */
export function blockOrTimeOut<TResult>(
  ctx: RedisExecutionContext,
  options: BlockOnKeysOptions<TResult>,
  timedOut: () => TResult,
): TResult | Promise<TResult> {
  if (ctx.inScript) return timedOut()
  return blockOnKeys(ctx, options).then(result => result ?? timedOut())
}

/**
 * Park a command that waits for something else than a key (WAIT, WAITAOF)
 * until the `wake` given to `arm` is called or `timeoutMs` (`0` = forever) is
 * over. CLIENT UNBLOCK ends the wait too, with ERROR as an error. `arm`
 * returns its teardown.
 */
export async function parkUntil(
  ctx: RedisExecutionContext,
  timeoutMs: number,
  arm: (wake: () => void) => () => void,
): Promise<void> {
  const { blockedCommands } = ctx.session.attributes
  const { clock } = ctx.server
  const deadline = timeoutMs === 0 ? Infinity : clock.waitTime() + timeoutMs
  let wake!: () => void
  const waitFor = new Promise<true>(resolve => {
    wake = () => resolve(true)
  })
  let error: RedisCommandError | undefined
  const command: UnblockableCommand = {
    keys: [],
    unblock(reason) {
      blockedCommands.delete(command)
      if (reason !== 'timeout') error = unblockError(reason)
      wake()
    },
  }

  const disarm = arm(wake)
  blockedCommands.add(command)
  try {
    let woken: true | null = null
    // Parks at least once, like blockOnKeys.
    do {
      const remaining = Math.max(0, deadline - clock.waitTime())
      woken = await ctx.park({
        waitFor,
        timeoutMs:
          deadline === Infinity
            ? undefined
            : Math.min(remaining, MAX_TIMER_DELAY_MS),
        signal: ctx.signal,
      })
    } while (woken === null && clock.waitTime() < deadline)
  } finally {
    blockedCommands.delete(command)
    disarm()
  }
  if (error) throw error
}

function unblockError(
  reason: Exclude<UnblockReason, 'timeout'> | RedisCommandError,
): RedisCommandError {
  return reason === 'error' ? errors.clientUnblocked() : reason
}

/** A parsed blocking timeout (`0` = forever) as park milliseconds. */
export function blockingTimeoutMs(timeoutMs: number): number | undefined {
  return timeoutMs === 0 ? undefined : timeoutMs
}

/**
 * `getTimeoutFromObjectOrReply` in milliseconds (XREAD BLOCK, WAIT): any
 * int64, `0` for no timeout. From 7.2 an end time past LLONG_MAX is out of
 * range; 6.2 / 7.0 let `tval + now` wrap to an end time that never comes, so
 * it blocks forever like 0 (see {@link parseBlockingTimeout}).
 */
export function parseTimeoutMs(
  token: Buffer,
  profile: CompatibilityProfile,
): number {
  const ms = parseInt64Token(token, errors.timeoutNotInteger)
  if (ms < 0n) {
    throw errors.timeoutNegative()
  }
  // eslint-disable-next-line no-restricted-properties -- a parser has no server
  if (ms > INT64_MAX - BigInt(Date.now())) {
    if (profile.has('timeout.ms-overflow-check')) {
      throw errors.timeoutOutOfRange()
    }
    return 0
  }
  return Number(ms)
}

/** `value > LLONG_MAX` for a binary float. */
function exceedsLlongMax(value: BinaryFloat): boolean {
  if (value.negative || value.mantissa === 0n) return false
  if (value.exponent >= 0) {
    return (
      value.exponent > 64 ||
      value.mantissa << BigInt(value.exponent) > INT64_MAX
    )
  }
  return value.mantissa > INT64_MAX << BigInt(-value.exponent)
}

/** `ceill(value)` or a truncating cast, as an exact integer. */
function wholeMilliseconds(value: BinaryFloat, roundUp: boolean): bigint {
  const { negative, mantissa, exponent } = value
  if (exponent >= 0) {
    const magnitude = mantissa << BigInt(exponent)
    return negative ? -magnitude : magnitude
  }
  const shift = BigInt(-exponent)
  const floor = mantissa >> shift
  const hasFraction = (mantissa & ((1n << shift) - 1n)) !== 0n
  if (negative) return -floor
  return roundUp && hasFraction ? floor + 1n : floor
}

/**
 * A blocking command's timeout in seconds (BLPOP, BLMOVE, BZMPOP, ...), read
 * the way `getTimeoutFromObjectOrReply` (timeout.c, UNIT_SECONDS) does, as
 * whole milliseconds (`0` = block forever) (#577).
 *
 * - The token goes through `string2ld()`: no leading or trailing space, no
 *   empty token, no NaN, hex floats welcome; else `timeout is not a float or
 *   out of range`.
 * - The milliseconds are `ftval * 1000.0` in an 80-bit `long double`
 *   ({@link longDoubleTimesThousand}), so `0.001` is a hair under 1 ms and
 *   `-0.001` a hair above -1 ms.
 * - More than LLONG_MAX ms (`inf`, `1e400`, `1e19`) is `timeout is out of
 *   range` from Redis 7.2 (`timeout.ms-overflow-check`); 6.2 / 7.0 cast it to
 *   LLONG_MIN, `timeout is negative`.
 * - The milliseconds round up from Redis 7.0.8 (`timeout.ceil-ms`) and are
 *   truncated before, so `-0.001` is no timeout everywhere and `0.001` is
 *   no timeout on 6.2; below that, `timeout is negative`.
 * - From 7.2 an end time past LLONG_MAX is out of range. 6.2 / 7.0 let it wrap
 *   to a negative time, which the timeout table sorts as an unsigned one: it
 *   never comes, so the client blocks forever (redis@7.0.15:src/timeout.c:98,
 *   149, 181).
 */
export function parseBlockingTimeout(
  token: Buffer,
  profile: CompatibilityProfile,
): number {
  if (parseLongDoubleMagnitude(token) === undefined) {
    throw errors.timeoutNotFloat()
  }

  const ms = longDoubleTimesThousand(token)
  const overflowCheck = profile.has('timeout.ms-overflow-check')
  if (overflowCheck && exceedsLlongMax(ms)) {
    throw errors.timeoutOutOfRange()
  }

  const whole = wholeMilliseconds(ms, profile.has('timeout.ceil-ms'))
  // Out of the long long range, the x87 cast gives LLONG_MIN.
  if (whole < 0n || whole > INT64_MAX) {
    throw errors.timeoutNegative()
  }
  if (whole === 0n) return 0
  // eslint-disable-next-line no-restricted-properties -- a parser has no server
  if (whole > INT64_MAX - BigInt(Date.now())) {
    if (overflowCheck) throw errors.timeoutOutOfRange()
    return 0
  }
  return Number(whole)
}

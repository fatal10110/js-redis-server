import type { AclUser } from '../state/acl-users'
import type { RedisDatabase } from '../state/database'
import type { RedisMonitorCommandEvent } from '../state/monitor-feed'
import type { RedisServerState } from '../state/server-state'
import type { CommandExecutor } from './command-executor'
import type { CommandPlan } from './command-definition'
import { ServerClock } from './clock'
import type { RedisCommandError } from './redis-error'
import type { RedisResult } from './redis-result'
import type { RespVersion } from './resp-encoder'

/** `setTimeout` takes at most a signed 32-bit delay. */
export const MAX_TIMER_DELAY_MS = 2 ** 31 - 1

export type ParkRequest<TValue> = {
  waitFor: Promise<TValue | null>
  /**
   * Optional synchronous view of a wake: registers a listener the command
   * calls in the same tick it settles `waitFor` because of a write. A
   * turn-aware park handler uses it to queue the resume while the writer still
   * holds the turn, so no command queued behind the writer can run first. A
   * wake is only a hint: the command re-checks its keys once resumed.
   */
  onWake?: (listener: () => void) => void
  timeoutMs?: number
  signal: AbortSignal
}

export type ParkHandler = <TValue>(
  request: ParkRequest<TValue>,
) => Promise<TValue | null>

export type ClientSessionMode = 'normal' | 'transaction' | 'subscribed'

/**
 * The three independent pub/sub registries a session can hold subscriptions in:
 * plain channels (`SUBSCRIBE`), shard channels (`SSUBSCRIBE`) and glob patterns
 * (`PSUBSCRIBE`).
 */
export type PubSubKind = 'channel' | 'shard' | 'pattern'

export type RedisMonitorContext = {
  readonly disabled?: boolean
  readonly defer?: boolean
  readonly clientAddress?: string
  readonly deferredEvents?: RedisMonitorCommandEvent[]
}

/**
 * CLIENT REPLY state of one connection, as real Redis' client flags:
 * `CLIENT_REPLY_OFF`, `CLIENT_REPLY_SKIP` (this command's reply is dropped)
 * and `CLIENT_REPLY_SKIP_NEXT` (set by CLIENT REPLY SKIP, armed for the next
 * command when this one is done).
 */
export type ClientReplyState = {
  off: boolean
  skip: boolean
  skipNext: boolean
}

/** What CLIENT UNBLOCK asks for: the timeout reply, or an UNBLOCKED error. */
export type UnblockReason = 'timeout' | 'error'

/** A command blocked on keys, as CLIENT UNBLOCK sees it. */
export type UnblockableCommand = {
  /** The keys it waits for; none for WAIT and WAITAOF. */
  readonly keys: readonly Buffer[]
  /** It is no write, so a replica may serve it to a READONLY client. */
  readonly reads?: boolean
  /**
   * End the wait now, with an error of its own if one is given: nothing
   * written from here on serves the command.
   */
  unblock(reason: UnblockReason | RedisCommandError): void
}

/**
 * What commands record about a client. It lives on the session, not in a
 * module: the root and `/core` bundles each have their own copy of every
 * module, and a client of one server must look the same to both (#767).
 */
export type ClientAttributes = {
  /** CLIENT SETNAME; `null` without a name. */
  name: Buffer | null
  /** CLIENT SETINFO LIB-NAME / LIB-VER. */
  libraryName: Buffer | null
  libraryVersion: Buffer | null
  noEvict: boolean
  noTouch: boolean
  /** CLIENT IMPORT-SOURCE: sees expired keys while the server is in import mode. */
  importSource: boolean
  /** CLIENT CAPA redirect; nothing unsets it. */
  redirectCapable: boolean
  /** The client's commands that are blocked on keys. */
  readonly blockedCommands: Set<UnblockableCommand>
  /**
   * Redis's `client.woff`: the server's replication offset after the client's
   * last command (from 7.2, its last write), which WAIT waits for.
   */
  replicationOffset: number
  readonly reply: ClientReplyState
}

export interface RedisClientSession {
  readonly id: string
  /**
   * CLIENT ID: a counter of the server's, taken as the client connects and
   * never reused.
   */
  readonly clientId: number
  readonly attributes: ClientAttributes
  readonly clientAddress?: string
  readonly connectedAtMs: number
  readonly selectedDatabase: number
  readonly mode: ClientSessionMode
  readonly protocolVersion: RespVersion
  readonly usesSubscribedReplyMode: boolean
  readonly clusterReadOnly: boolean
  /** Set by ASKING; cleared after the next command (see ClientSession). */
  readonly clusterAsking: boolean
  readonly isAuthenticated: boolean
  /** Who the connection is logged in as: `default` until it authenticates. */
  readonly user: AclUser
  /** Log in as a user whose password was checked. */
  logIn(user: AclUser): void
  /** Back to the default user, logged in only if it needs no password. */
  resetUser(): void
  /** The user is gone: back to the default one, not authenticated. */
  logOut(): void
  setProtocolVersion(version: RespVersion): void
  setClusterReadOnly(value: boolean): void
  setClusterAsking(value: boolean): void
  selectDatabase(database: number): void
  beginTransaction(): void
  /** `write`: the command counts for {@link hasQueuedWrite}. */
  queueTransaction(plan: CommandPlan, write?: boolean): void
  /** Inside MULTI: a write is queued (`mstate.cmd_flags & CMD_WRITE`). */
  readonly hasQueuedWrite: boolean
  drainTransaction(): CommandPlan[]
  discardTransaction(): void
  markTransactionDirty(): void
  isTransactionDirty(): boolean
  executeTransaction(plans: readonly CommandPlan[]): Promise<RedisResult>
  watch(keys: readonly Buffer[]): void
  unwatch(): void
  isWatchDirty(): boolean
  hasExpiredWatch(): boolean
  readonly pubsubChannelCount: number
  readonly pubsubShardChannelCount: number
  readonly pubsubPatternCount: number
  readonly pubsubSubscriptionCount: number
  /** What the connection is subscribed to: channels or patterns. */
  pubsubTargets(kind: PubSubKind): Buffer[]
  pubsubSubscribe(kind: PubSubKind, targets: readonly Buffer[]): RedisResult[]
  pubsubUnsubscribe(kind: PubSubKind, targets: readonly Buffer[]): RedisResult[]
  resetPubSub(): void
  deferPushesUntilAfterReply(): () => void
  /**
   * Queue a push for this connection. `beforeReply` skips every hold, so a
   * push made while this connection's own command runs goes out before its
   * reply.
   */
  enqueuePush(result: RedisResult, beforeReply?: boolean): void
  /** {@link enqueuePush} for a new push, counted in {@link outputBytes}. */
  sendPush(result: RedisResult, beforeReply?: boolean): void
  /**
   * `net_output_bytes_curr_cmd`: what was written to the client since its last
   * command ended, pushes included. Kept for CLUSTER SLOT-STATS, while that
   * counts.
   */
  outputBytes: number
  onReset(cleanup: () => void): () => void
  resetPushProducers(): void
  readonly monitoring: boolean
  startMonitor(frame: (event: RedisMonitorCommandEvent) => RedisResult): void
  /** Close the connection once the output made so far is written. */
  disconnect(reason?: string): void
  /**
   * CLIENT KILL by another client (`freeClient`): the connection is gone at
   * once. Its blocked command is not served any more, and output not written
   * yet is dropped.
   */
  kill(reason?: string): void
  /**
   * A command closed the connection but its reply was dropped (CLIENT REPLY),
   * so it stays open (`flags=c`), with its input ignored.
   */
  readonly closePending: boolean
  /**
   * Report an exception that is a bug in this server, not a Redis error: to
   * the connection's logger, else to `console.error`.
   */
  logInternalError(err: unknown): void
  // What CLIENT LIST / CLIENT INFO report beyond the fields above.
  /**
   * The server's end of the connection, `host:port` (`laddr=`); absent on a
   * connection with no address (CLIENT LIST then prints `addr`'s).
   */
  readonly localAddress?: string
  /**
   * The socket's file descriptor (`fd=`); absent without one (the in-process
   * wire), which CLIENT LIST prints as `-1`, Redis's own spelling.
   */
  readonly fd?: number
  /**
   * The command-table name of the last command the client sent (`cmd=`):
   * `container|subcommand` once lookup resolves subcommands (7.0+), `null`
   * before the first command or after one lookup did not find.
   */
  readonly lastCommand: string | null
  /** When the client last sent a command or got its reply (`idle=`). */
  readonly lastInteractionMs: number
  /**
   * Commands queued since MULTI, still counted while EXEC runs them
   * (`multi=`; `-1` outside a transaction).
   */
  readonly queuedCommandCount: number
  /** Identifies the EXEC that runs its queue; undefined outside one. */
  readonly runningTransaction?: symbol
  /**
   * CLIENT INFO's `multi=`: {@link queuedCommandCount}, except `0` on Valkey
   * 8.1+ for a client whose MULTI or WATCH allocated the multi state
   * (`client.info-multi-lazy-state`).
   */
  readonly clientInfoMultiCount: number
  /** Keys under WATCH (`watch=`). */
  readonly watchedKeyCount: number
  /** The keys {@link watchedKeyCount} counts, in the order they were watched. */
  watchedKeys(): readonly { database: number; key: Buffer }[]
}

/**
 * The slot a running script keeps to: its declared keys' slot, else the
 * first slot one of its commands touched, `null` until then. Redis keeps it
 * on the calling client (`original_c->slot`).
 */
export type ScriptSlotPin = { slot: number | null }

/**
 * The database a running script has selected (#566). Real Redis runs a
 * script's commands on its own client, which starts each run on the caller's
 * database, so a SELECT inside the script moves only the script's later
 * commands, never the caller. `selected` is `null` until the script's first
 * SELECT, meaning the caller's database.
 */
export type ScriptDatabase = { selected: number | null }

export interface RedisExecutionContext {
  readonly db: RedisDatabase
  readonly server: RedisServerState
  readonly session: RedisClientSession
  readonly executor: CommandExecutor
  readonly transactionReplay?: boolean
  /** The client sent the command as an inline request. */
  readonly inlineRequest?: boolean
  /** The running command's name as the client typed it. */
  readonly rawCommand?: Buffer
  /**
   * Set while the command runs inside a Lua script (`redis.call`/`pcall`),
   * mirroring real Redis' `CLIENT_SCRIPT` flag. Commands whose reply must be
   * reproducible across replicas — `SORT` over a set, today — branch on it.
   */
  readonly inScript?: boolean
  /**
   * Set on a cluster node while a script that must keep to one slot runs
   * (Redis 7.0+: a shebang script or a function, unless it declares
   * `allow-cross-slot-keys`). The cluster policy refuses a command whose
   * keys hash to another slot than the pin's, and pins the first slot a
   * command touches when the script declared no keys.
   */
  readonly scriptSlot?: ScriptSlotPin
  /**
   * Set while the command runs inside a Lua script: the database the script
   * has selected. SELECT changes it instead of the session's (#566).
   */
  readonly scriptDatabase?: ScriptDatabase
  /**
   * Set while the command runs inside a Lua script: the keys the script
   * command (EVAL, EVALSHA, FCALL, ...) declared. Before Redis 7.2 a tracking
   * client remembers these, not the inner command's keys (#252).
   */
  readonly scriptKeys?: readonly Buffer[]
  readonly monitor?: RedisMonitorContext
  readonly signal: AbortSignal
  park: ParkHandler
  /**
   * For a blocked command that a ready key makes the server process again
   * (`blocking.reexecute-on-wake`): the error of a policy that refuses it now
   * (`ACL SETUSER` took the key away, its slot is being resharded). The command
   * must end with it.
   */
  readonly refuseRerun?: () => RedisCommandError | undefined
}

export function createDefaultParkHandler(
  clock = new ServerClock(),
): ParkHandler {
  return request =>
    new Promise((resolve, reject) => {
      if (request.signal.aborted) {
        reject(createAbortError())
        return
      }

      let settled = false
      let timer: NodeJS.Timeout | undefined
      let stopFollowingClock: (() => void) | undefined

      const cleanup = () => {
        if (timer) {
          clearTimeout(timer)
        }
        stopFollowingClock?.()
        request.signal.removeEventListener('abort', onAbort)
      }

      const settle = (callback: () => void) => {
        if (settled) return
        settled = true
        cleanup()
        callback()
      }

      const onAbort = () => {
        settle(() => reject(createAbortError()))
      }

      request.signal.addEventListener('abort', onAbort, { once: true })

      if (request.timeoutMs !== undefined) {
        const expire = () => settle(() => resolve(null))
        const deadline = clock.waitTime() + request.timeoutMs
        timer = setTimeout(expire, request.timeoutMs)
        stopFollowingClock = clock.onMove(() => {
          clearTimeout(timer)
          const left = deadline - clock.waitTime()
          if (left <= 0) {
            expire()
            return
          }
          timer = setTimeout(expire, Math.min(left, MAX_TIMER_DELAY_MS))
        })
      }

      request.waitFor.then(
        value => settle(() => resolve(value)),
        err => settle(() => reject(err)),
      )
    })
}

/**
 * Park handler for commands replayed inside MULTI/EXEC.
 *
 * Blocking commands (BLPOP, BLMOVE, BLMPOP, BZMPOP, XREAD BLOCK, ...) must not
 * actually block here: real Redis runs them non-blocking inside a transaction
 * and returns the immediate "nothing happened" result (e.g. BLPOP -> nil). This
 * resolves `null` straight away — the same timeout sentinel a real park returns
 * on expiry — so the command takes its non-blocking branch and its `finally`
 * cleanup (wakeup-subscription teardown) runs.
 *
 * Unlike a bare `async () => null`, it still *honors* the park request:
 *  - it attaches a no-op handler to `request.waitFor`, so a command whose wait
 *    rejects never surfaces an unhandled promise rejection (mirrors
 *    {@link createDefaultParkHandler}, which consumes `waitFor`);
 *  - it rejects with an AbortError if the session signal is already aborted, so
 *    a transaction aborted mid-EXEC propagates immediately instead of swallowing
 *    the abort.
 *
 * Commands MUST release any wakeup subscription in a `finally` around
 * `ctx.park(...)`, never by chaining off `waitFor` — a non-blocking park may
 * resolve without `waitFor` ever settling.
 */
export function createNonBlockingParkHandler(): ParkHandler {
  return request => {
    // Consume waitFor; we never await its value but a rejection must not leak.
    request.waitFor.catch(() => {})

    if (request.signal.aborted) {
      return Promise.reject(createAbortError())
    }

    return Promise.resolve(null)
  }
}

/**
 * Deterministic `AbortError` for the park handlers: a parked command sees this
 * however the session was aborted, so `controller.abort('bye')` cannot surface
 * a bare string out of `ctx.park(...)`.
 *
 * `ClientSession` instead uses `signal.throwIfAborted()`, which rethrows
 * `signal.reason` verbatim — that path yields an `AbortError` only for the
 * default abort. No message is matched on anywhere; `name === 'AbortError'` is
 * the only assertion in the tree.
 */
export function createAbortError(): Error {
  const err = new Error('The operation was aborted')
  err.name = 'AbortError'
  return err
}

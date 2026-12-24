import { createBackend } from './backend'
import { ClientSession } from './core/client-session'
import type { CompatibilitySpec } from './core/compatibility'
import type { CommandExecutor } from './core/command-executor'
import {
  decodeRedisValue,
  toRedisArgument,
  type ClientDecodeOptions,
  type NativeRedisReply,
  type ReturnNestedErrors,
} from './core/decode-redis-value'
import {
  ExecCommandAbortError,
  NoAuthError,
  RedisAskError,
  RedisClusterDownError,
  RedisCommandError,
  RedisCrossSlotError,
  RedisMovedError,
  RedisTryAgainError,
  UnknownRedisCommandError,
  UnknownSubcommandError,
  WrongNumberOfArgumentsError,
  WrongTypeRedisError,
} from './core/redis-error'
import type { RedisValue } from './core/redis-value'
import { RedisResult } from './core/redis-result'
import type { MockClock } from './mock-clock'
import type { SeedEntry } from './seed'
import type { EnableDebugCommand, RedisServerState } from './state'

/** A command argument the in-memory client accepts. */
export type RedisCommandArgument = string | number | Buffer

/**
 * Native JS value an in-memory reply decodes to. An error *inside* a reply (a
 * command of an `EXEC` that failed) is a {@link RedisCommandError} in its place.
 */
export type RedisNativeReply = NativeRedisReply<Error>

export type InMemoryRedisClientOptions = {
  /** The state to serve: `mock.state`, or `server` of a cluster node handle. */
  server: RedisServerState
  executor: CommandExecutor
  /** Initial selected database (default 0). */
  database?: number
  /** Return `Buffer`s for bulk-string/verbatim replies instead of utf8 strings. */
  returnBuffers?: boolean
  /**
   * Called once when the connection closes, by `close()` or from the server
   * side (QUIT, CLIENT KILL) — used to tear down owned state.
   */
  onClose?: () => void
}

/**
 * How this client reads a {@link RedisValue}, and therefore where it diverges
 * from the node-redis facade's `NODE_REDIS_DECODE_OPTIONS`. Exported so a test
 * can assert the two apart — the divergences are deliberate, and a silent
 * re-convergence is the failure mode worth catching.
 *
 * `returnBuffers` is per-connection and layered on top in the constructor.
 */
export const IN_MEMORY_DECODE_OPTIONS: ClientDecodeOptions &
  ReturnNestedErrors = {
  // Widen past Number.MAX_SAFE_INTEGER rather than lose precision. Deliberately
  // *unlike* a real client (none of them widen) — callers here read replies
  // directly rather than comparing against real-client output.
  narrowBigInt: 'when-safe',
  // RESP2 encodes a push as `[name, ...items]` on the wire (a pub/sub message
  // is `["message", channel, payload]`); keep the type tag so push-mode
  // consumers see the same shape a real client would.
  pushShape: 'tagged',
  error: replyError,
  // The array EXEC replies carries each failed command's error next to the
  // other replies, and the transaction ran either way.
  nestedErrors: 'return',
}

/** Error codes only one exported class stands for. */
const ERROR_CLASS_BY_CODE = new Map<string, { prototype: RedisCommandError }>([
  ['WRONGTYPE', WrongTypeRedisError],
  ['NOAUTH', NoAuthError],
  ['CROSSSLOT', RedisCrossSlotError],
  ['MOVED', RedisMovedError],
  ['ASK', RedisAskError],
  ['TRYAGAIN', RedisTryAgainError],
  ['CLUSTERDOWN', RedisClusterDownError],
])

/** The exported classes whose code other errors share: told apart by text. */
const ERROR_CLASS_BY_TEXT: readonly [
  RegExp,
  { prototype: RedisCommandError },
][] = [
  [/^ERR unknown command /, UnknownRedisCommandError],
  [/^ERR unknown subcommand /i, UnknownSubcommandError],
  [/^ERR wrong number of arguments for /, WrongNumberOfArgumentsError],
  [/^EXECABORT Transaction discarded because of: /, ExecCommandAbortError],
]

/**
 * The error an `-ERR` reply becomes: its message is the full text on the wire,
 * code included, and its class the exported subclass for that reply, if there
 * is one. The subclasses build their own message from other arguments, so the
 * prototype is set instead of calling their constructors.
 */
function replyError(text: string, code?: string): RedisCommandError {
  const errorClass =
    ERROR_CLASS_BY_CODE.get(code ?? '') ??
    ERROR_CLASS_BY_TEXT.find(([pattern]) => pattern.test(text))?.[1] ??
    RedisCommandError
  return Object.setPrototypeOf(
    new RedisCommandError(text, code),
    errorClass.prototype,
  )
}

function closedError(): Error {
  return new Error('InMemoryRedisClient is closed')
}

/**
 * Socketless, high-level client that drives the **same** command pipeline as a
 * networked client through an in-process {@link ClientSession} — bypassing both
 * the TCP loopback and RESP encoding/decoding. Intended for tests that just need
 * to issue commands and read native JS replies without pulling in a real client
 * library.
 *
 * Push-mode commands (SUBSCRIBE / PSUBSCRIBE / SSUBSCRIBE / MONITOR) resolve to
 * their immediate reply; the frames that follow arrive through {@link pushes}.
 */
export class InMemoryRedisClient {
  private readonly session: ClientSession
  private readonly decodeOptions: ClientDecodeOptions & ReturnNestedErrors
  private readonly onClose?: () => void
  private closed = false
  /** Pushes not read yet when the server side closed the connection. */
  private unreadPushes: RedisResult[] = []

  constructor(options: InMemoryRedisClientOptions) {
    this.session = new ClientSession({
      server: options.server,
      executor: options.executor,
      database: options.database,
      closeConnection: () => this.closeSession(),
    })
    this.decodeOptions = {
      ...IN_MEMORY_DECODE_OPTIONS,
      returnBuffers: options.returnBuffers ?? false,
    }
    this.onClose = options.onClose
  }

  /**
   * Run a single command (e.g. `client.command('SET', 'k', 'v')`) and resolve
   * to its native reply. Throws a {@link RedisCommandError} for `-ERR` replies,
   * mirroring what a real client surfaces; an error inside an array, such as
   * the reply of `EXEC`, is returned in its place.
   *
   * Resolves to `undefined` when the server sends no reply at all (`CLIENT
   * REPLY OFF` / `SKIP`). Rejects once the connection is closed, whether by
   * {@link close}, `QUIT` or `CLIENT KILL`, and then also for a command that
   * was still waiting; one that had not started does not run. A command the
   * server drops the connection for (`POST`, `Host:`) rejects the same way, as
   * does an `EXEC` that ran a `CLIENT KILL` of this connection before its last
   * command. A `QUIT` or `CLIENT KILL` of itself whose reply is dropped leaves
   * the connection open, and what follows resolves to `undefined` without
   * running.
   *
   * Push-mode commands (MONITOR / SUBSCRIBE / …) resolve to their *immediate*
   * reply (MONITOR's `OK`, the subscribe confirmation); their server-initiated
   * frames are delivered through {@link pushes}. A multi-target (UN)SUBSCRIBE
   * resolves to its first confirmation; the rest arrive through
   * {@link pushes}, ahead of any message.
   */
  async command(
    name: string,
    ...args: RedisCommandArgument[]
  ): Promise<RedisNativeReply | undefined> {
    if (this.closed) {
      throw closedError()
    }

    let result: RedisResult
    try {
      result = await this.session.execute(
        Buffer.from(name),
        args.map(toRedisArgument),
      )
    } catch (err) {
      // Closing aborts what was parked or still waiting for its turn.
      throw this.closed ? closedError() : err
    }
    if (this.closed) {
      throw closedError()
    }

    // The reply has been "delivered": the rest of a multi-target SUBSCRIBE's
    // confirmations follow it, then whatever the command held back until now
    // (MONITOR's first feed lines, a RESP3 PUBLISH's own message).
    for (const frame of result.options?.trailingFrames ?? []) {
      this.session.enqueuePush(RedisResult.create(frame))
    }
    result.options?.afterReply?.()

    const { close, disconnect, omitReply, dropOutput, exit, incomplete } =
      result.options ?? {}
    if (close || disconnect) {
      this.closeSession()
    }
    if (dropOutput && !exit) {
      // Dropped without a word (`POST`, `Host:`), not answered.
      throw closedError()
    }
    if (omitReply) {
      return undefined
    }
    if (incomplete) {
      // The connection closed in the middle of the reply.
      throw closedError()
    }
    return this.decode(result.value)
  }

  /** Alias for {@link InMemoryRedisClient.command}. */
  send(
    name: string,
    ...args: RedisCommandArgument[]
  ): Promise<RedisNativeReply | undefined> {
    return this.command(name, ...args)
  }

  /**
   * True once the last command put the connection into *push mode* — MONITOR,
   * or a SUBSCRIBE/PSUBSCRIBE/SSUBSCRIBE that entered subscribed mode.
   * Consumers should switch to draining {@link pushes} while this holds.
   */
  get streaming(): boolean {
    return this.session.monitoring || this.session.mode === 'subscribed'
  }

  /**
   * Server-initiated frames for a connection in *push mode* — pub/sub messages,
   * the 2nd..Nth confirmations of a multi-target (UN)SUBSCRIBE, and MONITOR
   * lines — decoded to native replies. Iterate it after issuing
   * SUBSCRIBE/PSUBSCRIBE/MONITOR. Ends when `signal` aborts or the connection
   * is closed; what arrived before a `QUIT` or `CLIENT KILL` is still read.
   */
  async *pushes(signal?: AbortSignal): AsyncIterable<RedisNativeReply> {
    // The session ends the read itself when it closes.
    const reader = signal ?? this.session.signal
    for await (const frame of this.session.readPushes(reader)) {
      yield this.decode(frame.value)
    }
    while (!signal?.aborted && this.unreadPushes.length > 0) {
      yield this.decode(this.unreadPushes.shift()!.value)
    }
  }

  close(): void {
    this.closeSession()
    this.unreadPushes = []
  }

  /** The connection is gone, whichever side closed it. */
  private closeSession(): void {
    if (this.closed) {
      return
    }
    this.closed = true
    this.unreadPushes = this.session.takePushes()
    this.session.close()
    this.onClose?.()
  }

  private decode(value: RedisValue): RedisNativeReply {
    // The protocol is read off the session at decode time, not pinned at
    // construction: `HELLO` can switch it mid-connection, and it decides the
    // shape of every protocol-dependent reply — maps, pairs, doubles, big
    // numbers and booleans (see `DecodeRedisValueOptions.version`).
    return decodeRedisValue(value, {
      ...this.decodeOptions,
      version: this.session.protocolVersion,
      profile: this.session.server.profile,
    })
  }
}

export type CreateInMemoryRedisOptions = {
  /** Logical database count (defaults to 16, matching real Redis). */
  databaseCount?: number
  /** Pre-populate the keyspace before any connection is opened. */
  seed?: readonly SeedEntry[]
  /** Allow DEBUG (Redis' `enable-debug-command`); defaults to `no`. */
  enableDebugCommand?: EnableDebugCommand
  /** Redis/Valkey version to emulate (defaults to `redis-8.0`). */
  compatibility?: CompatibilitySpec
  /**
   * Makes the random answers (`SPOP`, `SRANDMEMBER`, `RANDOMKEY`, `HRANDFIELD`,
   * `ZRANDMEMBER`, Lua's `math.random`, ...) repeat: servers with the same seed
   * answer the same commands the same. An integer from 0 to 4294967295. Unset
   * by default: random, and `math.random` as on a real server.
   */
  randomSeed?: number
  /** The time the mock goes by, for a test to move; see {@link MockClock}. */
  clock?: MockClock
}

/** Per-connection options for {@link InMemoryRedis.connect}. */
export type ConnectOptions = {
  /** Initial selected database (default 0). */
  database?: number
  /** Return `Buffer`s for bulk-string/verbatim replies instead of utf8 strings. */
  returnBuffers?: boolean
}

/**
 * A socketless in-memory Redis *instance* — one shared keyspace + command
 * pipeline that many {@link InMemoryRedisClient} connections can drive at once.
 * Because connections share the underlying {@link RedisServerState}, a `MONITOR`
 * / `SUBSCRIBE` on one connection observes commands run on another, and a
 * `BLPOP` blocks until another connection writes the key — exactly like real
 * Redis. `close()` tears the whole instance down.
 */
export class InMemoryRedis {
  constructor(
    private readonly state: RedisServerState,
    private readonly executor: CommandExecutor,
  ) {}

  /** Open a new connection (its own {@link ClientSession}) over this keyspace. */
  connect(options: ConnectOptions = {}): InMemoryRedisClient {
    return new InMemoryRedisClient({
      server: this.state,
      executor: this.executor,
      database: options.database,
      returnBuffers: options.returnBuffers,
    })
  }

  close(): void {
    this.state.close()
  }
}

/**
 * Build a socketless {@link InMemoryRedis} instance with its own keyspace +
 * command pipeline. Open one or more connections with {@link InMemoryRedis.connect}.
 */
export async function createInMemoryRedis(
  options: CreateInMemoryRedisOptions = {},
): Promise<InMemoryRedis> {
  const backend = createBackend({
    databaseCount: options.databaseCount,
    enableDebugCommand: options.enableDebugCommand,
    compatibility: options.compatibility,
    randomSeed: options.randomSeed,
    clock: options.clock?.serverClock,
  })
  if (options.seed) {
    await backend.seed(options.seed)
  }

  const { state, executor } = backend.nodes[0]
  return new InMemoryRedis(state, executor)
}

export type CreateInMemoryClientOptions = CreateInMemoryRedisOptions &
  ConnectOptions

/**
 * Convenience wrapper: an {@link InMemoryRedis} instance with a single owned
 * connection. `client.close()` tears the whole instance down. For multiple
 * connections over one keyspace (pub/sub, MONITOR, cross-connection blocking),
 * use {@link createInMemoryRedis} and call `connect()` per connection.
 */
export async function createInMemoryClient(
  options: CreateInMemoryClientOptions = {},
): Promise<InMemoryRedisClient> {
  const instance = await createInMemoryRedis(options)
  const client = instance.connect({
    database: options.database,
    returnBuffers: options.returnBuffers,
  })
  return wrapWithInstanceClose(client, instance)
}

/** Wires a single client's `close()` to also tear down the instance it owns. */
function wrapWithInstanceClose(
  client: InMemoryRedisClient,
  instance: InMemoryRedis,
): InMemoryRedisClient {
  const close = client.close.bind(client)
  client.close = () => {
    close()
    instance.close()
  }
  return client
}

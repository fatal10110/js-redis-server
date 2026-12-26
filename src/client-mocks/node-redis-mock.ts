import { EventEmitter } from 'node:events'
import { createRequire } from 'node:module'
import {
  createBackend,
  SOCKETLESS_CLUSTER_BASE_PORT,
  type Backend,
} from '../backend'
import { ClientSession } from '../core/client-session'
import type { CommandExecutor } from '../core/command-executor'
import type {
  CompatibilityProfile,
  CompatibilitySpec,
} from '../core/compatibility'
import {
  decodeRedisMapEntries,
  decodeRedisValue,
  redisErrorText,
  type ClientDecodeOptions,
  type NativeRedisReply,
  type ReturnNestedErrors,
} from '../core/decode-redis-value'
import { RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import type { RedisValue } from '../core/redis-value'
import type { RespVersion } from '../core/resp-encoder'
import type { MockClock } from '../mock-clock'
import {
  REDIS_CLUSTER_SLOT_COUNT,
  type EnableDebugCommand,
  type RedisClusterNode,
  type RedisClusterTopology,
  type RedisServerState,
} from '../state'
import { keyHashSlot } from '../state/cluster-topology'
import {
  FacadeConnection,
  shouldReconnect,
  type NodeRedisReconnectStrategy,
} from './node-redis-connection'
import { ClusterRouting, runWithPolicies } from './node-redis-cluster-policies'
import type { NodeRedisCommandName } from './node-redis-command-names'
import {
  nodeRedisCommandSet,
  parseNodeRedisCommand,
  transformReplyFor,
  type NodeRedisCommandDefinition,
  type NodeRedisCommandParser,
  type NodeRedisCommandSet,
  type NodeRedisTransformReply,
} from './node-redis-commands'
import { scanPages } from './node-redis-scan-iterator'
import {
  decodeWithTypeMapping,
  type NodeRedisCommandOptions,
  type NodeRedisTypeMapping,
} from './node-redis-type-mapping'

/**
 * In-memory drop-in for the `node-redis` (`redis` package) client.
 *
 * node-redis exposes no socket/connector hook (its `#socketFactory` is private),
 * so unlike the ioredis path we cannot drive the *real* client over a virtual
 * socket. Instead this is a **hand-written facade** (the plan's "Tier 2") that
 * replicates node-redis' public surface and routes every command through the
 * shared in-memory command pipeline via a per-connection {@link ClientSession} —
 * the exact same pipeline used by the networked server, MULTI/EXEC and Lua.
 *
 * Scope is deliberately honest: a curated set of camelCase methods carries
 * node-redis-correct return types, and EVERYTHING ELSE falls through to the
 * generic {@link NodeRedisMockClient.sendCommand} escape hatch, which decodes
 * replies to native JS via the shared {@link decodeReply}. This avoids the
 * `ioredis-mock` whack-a-mole trap of hand-shaping every command's reply.
 */

// node-redis throws its own error types (`instanceof WatchError` / `ErrorReply`
// is the documented user idiom), so when the `redis` package is present — it
// always is, since it's the thing being mocked — surface the real classes, and
// follow the installed version where their behavior differs. Resolved once, on
// first need, and cached. Local stand-ins cover what `redis` does not export.
type ErrorReplyConstructor = new (message: string) => Error
type RedisErrorConstructors = {
  WatchError: new (message?: string) => Error
  ErrorReply: ErrorReplyConstructor
  /**
   * The class a server `-ERR` reply decodes to. node-redis v5+ decodes it into
   * `SimpleError` (a subclass of `ErrorReply`); v4 has no `SimpleError` and
   * decodes it into `ErrorReply` itself, so that is the fallback.
   */
  SimpleError: ErrorReplyConstructor
  /**
   * What `exec()` throws when any queued command failed. `undefined` on a
   * `redis` that predates it (< 4.6.12): that `exec()` never throws for a
   * failed command — it resolves, with the error inline in the reply array.
   */
  MultiErrorReply:
    (new (replies: unknown[], errorIndexes: number[]) => Error) | undefined
  ClientClosedError: new () => Error
  DisconnectsClientError: new () => Error
  SocketClosedUnexpectedlyError: new () => Error
  AbortError: new () => Error
  ScanIteratorInterruptedError: new (cause: unknown, message: string) => Error
  /** `undefined` on a `redis` that rejects with the last redirect instead. */
  MaxCommandRedirectionsError: (new (cause: Error) => Error) | undefined
}

// Local stand-ins, used when `redis` cannot be required at all (they then model
// v6.4, the version this facade tracks) or lacks one of the classes. They mirror
// node-redis' own classes: same message, same `name` ('Error' — none of the
// real classes assigns one), and the same `constructor.name`, which is what
// `util.inspect` and assertion libraries print. None is `instanceof` a class a
// user can import, so code that must work without `redis` matches `message`.
class WatchError extends Error {
  constructor(message = 'One (or more) of the watched keys has been changed') {
    super(message)
  }
}
class ErrorReply extends Error {}
class SimpleError extends ErrorReply {}
class MultiErrorReply extends ErrorReply {
  constructor(
    readonly replies: unknown[],
    readonly errorIndexes: number[],
  ) {
    super(
      `${errorIndexes.length} commands failed, see .replies and .errorIndexes for more information`,
    )
  }
  *errors(): IterableIterator<unknown> {
    for (const index of this.errorIndexes) {
      yield this.replies[index]
    }
  }
}
class ClientClosedError extends Error {
  constructor() {
    super('The client is closed')
  }
}
class DisconnectsClientError extends Error {
  constructor() {
    super('Disconnects client')
  }
}
class SocketClosedUnexpectedlyError extends Error {
  constructor() {
    super('Socket closed unexpectedly')
  }
}

class AbortError extends Error {
  constructor() {
    super('The command was aborted')
  }
}

class ScanIteratorInterruptedError extends Error {
  constructor(cause: unknown, message: string) {
    super(message, { cause })
  }
}
class MaxCommandRedirectionsError extends Error {
  constructor(cause: Error) {
    super('Too many Cluster redirections', { cause })
  }
}

const STAND_IN_REDIS_ERRORS: RedisErrorConstructors = {
  WatchError,
  ErrorReply,
  SimpleError,
  MultiErrorReply,
  ClientClosedError,
  DisconnectsClientError,
  SocketClosedUnexpectedlyError,
  AbortError,
  ScanIteratorInterruptedError,
  MaxCommandRedirectionsError,
}

let resolvedRedisErrors: RedisErrorConstructors | undefined

/**
 * node-redis' own error classes, resolved on first need and cached.
 *
 * - **Lazy.** Importing this module must do no work (`"sideEffects": false`),
 *   and ioredis-only consumers import it too, so nothing here may load the
 *   optional `redis` peer at import time — only the first facade client
 *   constructed ({@link CommandRunner}'s constructor) or the first error
 *   decoded does.
 * - **Synchronous.** `destroy()` throws synchronously, so the close path cannot
 *   await an import. `redis` and `@redis/client` are CommonJS-only packages (no
 *   `exports` map), so `require` returns the very module instance an ESM
 *   `import … from 'redis'` sees — the classes are identical and `instanceof`
 *   holds for ESM and CJS consumers alike.
 * - **Resolved from this module's own location**, as a static import would be.
 * - **Per class.** Older `redis` releases lack some classes — `ErrorReply`
 *   arrived in redis 4.1.0, `MultiErrorReply` in 4.6.12 (@redis/client 1.5.13),
 *   `SimpleError` in v5 — and a missing one must not cost the ones that do
 *   exist: `instanceof ClientClosedError` has to keep holding on every version
 *   that exports it. A missing `SimpleError` becomes `ErrorReply` and a missing
 *   `MultiErrorReply` stays `undefined`, as that version behaves; any other
 *   missing class falls back to its stand-in alone.
 */
function redisErrors(): RedisErrorConstructors {
  resolvedRedisErrors ??= loadRedisErrors()
  return resolvedRedisErrors
}

function requireRedis(): Record<string, unknown> | undefined {
  try {
    return createRequire(__filename)('redis') as Record<string, unknown>
  } catch {
    return undefined
  }
}

function loadRedisErrors(): RedisErrorConstructors {
  const redis = requireRedis()
  if (!redis) {
    return STAND_IN_REDIS_ERRORS
  }
  const exported = <K extends keyof RedisErrorConstructors>(
    name: K,
  ): RedisErrorConstructors[K] | undefined => {
    const value = redis[name]
    return typeof value === 'function'
      ? (value as RedisErrorConstructors[K])
      : undefined
  }

  const errorReply = exported('ErrorReply') ?? ErrorReply
  return {
    WatchError: exported('WatchError') ?? WatchError,
    ErrorReply: errorReply,
    SimpleError: exported('SimpleError') ?? errorReply,
    MultiErrorReply: exported('MultiErrorReply'),
    ClientClosedError: exported('ClientClosedError') ?? ClientClosedError,
    DisconnectsClientError:
      exported('DisconnectsClientError') ?? DisconnectsClientError,
    SocketClosedUnexpectedlyError:
      exported('SocketClosedUnexpectedlyError') ??
      SocketClosedUnexpectedlyError,
    AbortError: exported('AbortError') ?? AbortError,
    ScanIteratorInterruptedError:
      exported('ScanIteratorInterruptedError') ?? ScanIteratorInterruptedError,
    MaxCommandRedirectionsError: exported('MaxCommandRedirectionsError'),
  }
}

/** A close-path error, synchronously — `destroy()` cannot await. */
function closeError(
  which:
    | 'ClientClosedError'
    | 'DisconnectsClientError'
    | 'SocketClosedUnexpectedlyError',
) {
  return new (redisErrors()[which])()
}

/** Thrown by any call on a closed client, a redundant close included. */
function clientClosedError(): Error {
  return closeError('ClientClosedError')
}

/**
 * Real node-redis' `destroy()` flushes the in-flight command queue with this
 * (`client/index.js`: `#queue.flushAll(new DisconnectsClientError())`), and
 * `disconnect()` is an alias for `destroy()`.
 */
function disconnectsClientError(): Error {
  return closeError('DisconnectsClientError')
}

/** What a command rejects with when the server closed its connection. */
function socketClosedError(): Error {
  return closeError('SocketClosedUnexpectedlyError')
}

let resolvedDefaultResp: NodeRedisRespVersion | undefined

/**
 * The protocol a node-redis client negotiates when given no `RESP` option,
 * resolved like the error classes above (lazily, from the installed `redis`,
 * cached). node-redis v6 exports `DEFAULT_RESP` (3) and opens every connection
 * with `HELLO 3`; v4 and v5 export no such constant and stay on RESP2 unless
 * asked (`@redis/client` 5.x: `this.#options.RESP ?? 2`). Without `redis`
 * at all the facade models v6, as its error stand-ins do.
 */
function nodeRedisDefaultResp(): NodeRedisRespVersion {
  resolvedDefaultResp ??= loadDefaultResp()
  return resolvedDefaultResp
}

function loadDefaultResp(): NodeRedisRespVersion {
  const redis = requireRedis()
  if (!redis) {
    return 3
  }
  const declared = redis.DEFAULT_RESP
  return declared === 2 || declared === 3 ? declared : 2
}

/** A command argument node-redis accepts on the wire. */
export type NodeRedisCommandArgument = string | Buffer

/**
 * Native JS value a reply decodes to. An error nested in an array or map is an
 * `Error` (node-redis' `SimpleError`) in place; a top-level one is thrown.
 */
export type NodeRedisReply = NativeRedisReply<Error>

export type NodeRedisMockClusterOptions = {
  masters: number
  replicas?: number
  /**
   * node-redis' `createCluster({ useReplicas })`: list the replicas (in
   * `replicas`, `slots` and `nodeByAddress`) and send read-only commands to the
   * nodes of the slot's shard in turn. Off by default, as in node-redis.
   */
  useReplicas?: boolean
}

/** A protocol version node-redis' `RESP` client option accepts. */
export type NodeRedisRespVersion = 2 | 3

/** Client options shared by the standalone and the cluster facade. */
export type NodeRedisMockClientOptions = {
  /**
   * The protocol the client negotiates on connect, like node-redis' own `RESP`
   * option. Defaults to the installed node-redis' default: RESP3 on v6 (and
   * when `redis` is not installed), RESP2 on v4 and v5. `HELLO` still switches
   * it mid-connection.
   */
  RESP?: NodeRedisRespVersion
  /**
   * node-redis' `socket` options, of which only `reconnectStrategy` means
   * anything without a socket: whether the client (on a cluster, the node's)
   * reconnects after the server closed its connection. It does by default;
   * `false` leaves it closed.
   */
  socket?: { reconnectStrategy?: NodeRedisReconnectStrategy }
  /** node-redis' `commandOptions`: the defaults of every command. */
  commandOptions?: NodeRedisCommandOptions
}

/** What {@link NodeRedisMockClient.duplicate} can override. */
export type NodeRedisMockClientOverrides = NodeRedisMockClientOptions & {
  /**
   * node-redis' `readonly`: connect in `READONLY` mode, in which a cluster
   * replica serves reads. The replicas' `cluster.nodeClient()`s have it.
   */
  readonly?: boolean
}

/** What {@link NodeRedisMockCluster.duplicate} can override. */
export type NodeRedisMockClusterOverrides = NodeRedisMockClientOptions &
  Pick<NodeRedisMockClusterOptions, 'useReplicas'>

type NodeRedisMockServerOptions = NodeRedisMockClientOptions & {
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

export type CreateNodeRedisMockStandaloneOptions =
  NodeRedisMockServerOptions & { cluster?: undefined; databaseCount?: number }

export type CreateNodeRedisMockClusterOptions = NodeRedisMockServerOptions & {
  cluster: NodeRedisMockClusterOptions
}

export type CreateNodeRedisMockOptions =
  CreateNodeRedisMockStandaloneOptions | CreateNodeRedisMockClusterOptions

/** node-redis' `ZRANGE` options (its `ZRangeOptions`). */
export type NodeRedisZRangeOptions = {
  BY?: 'SCORE' | 'LEX'
  REV?: boolean
  LIMIT?: { offset: number; count: number }
}

/** A single `{ score, value }` member for ZADD-style methods. */
export type NodeRedisZMember = { score: number; value: string }

/**
 * A cluster node as node-redis' `cluster.masters` / `cluster.slots` list it.
 * Real node-redis also hangs its connection (`client`, `connectPromise`) on
 * it; get it with {@link NodeRedisMockCluster.nodeClient}.
 */
export type NodeRedisMockClusterNode = {
  id: string
  host: string
  port: number
  /** `host:port`. */
  address: string
  readonly: boolean
}

/** One entry of node-redis' `cluster.slots`: the shard owning the slot. */
export type NodeRedisMockClusterShard = {
  master: NodeRedisMockClusterNode
  /** Only with `useReplicas`. */
  replicas?: NodeRedisMockClusterNode[]
}

/**
 * Listener invoked for each delivered pub/sub message: `(message, channel)`, as
 * `Buffer`s when it was registered with `bufferMode`.
 */
export type NodeRedisPubSubListener<BufferMode extends boolean = false> = (
  message: BufferMode extends true ? Buffer : string,
  channel: BufferMode extends true ? Buffer : string,
) => void

/** The listeners of one channel or pattern, as node-redis' `ChannelListeners`. */
type PubSubListeners = {
  strings: Set<NodeRedisPubSubListener>
  buffers: Set<NodeRedisPubSubListener<true>>
}

/**
 * node-redis' variadic argument (`RedisVariadicArgument`): one value or an
 * array of them, sent in order. The facade's variadic methods also take them
 * as rest arguments (`sAdd(key, 'a', 'b')`), which real node-redis does not.
 */
export type NodeRedisVariadicArgument =
  NodeRedisCommandArgument | readonly NodeRedisCommandArgument[]

/** `set()` options, in node-redis' shape and emitted in its order. */
export type NodeRedisSetOptions = {
  expiration?:
    | 'KEEPTTL'
    | { type: 'KEEPTTL' }
    | { type: 'EX' | 'PX' | 'EXAT' | 'PXAT'; value: number }
  EX?: number
  PX?: number
  EXAT?: number
  PXAT?: number
  KEEPTTL?: boolean
  /** `'NX'`, `'XX'`, or a compare condition followed by {@link matchValue}. */
  condition?: string
  matchValue?: NodeRedisCommandArgument
  NX?: boolean
  XX?: boolean
  GET?: boolean
}

/** A hash field or value; numbers are sent as their decimal string. */
export type NodeRedisHashValue = NodeRedisCommandArgument | number

/** `hSet(key, fields)`'s multi-field forms: an object, a `Map`, or tuples / a flat list. */
export type NodeRedisHashFields =
  | Record<string, NodeRedisHashValue>
  | Map<NodeRedisHashValue, NodeRedisHashValue>
  | readonly (NodeRedisHashValue | readonly NodeRedisHashValue[])[]

/**
 * `mSet()`'s forms: `[key, value]` tuples, a flat `[k, v, k, v]` list, or an
 * object. Strings and Buffers only, as node-redis types them: a number is
 * passed through and rejected by the encoder, as node-redis does.
 */
export type NodeRedisMSetArguments =
  | readonly (readonly [
      key: NodeRedisCommandArgument,
      value: NodeRedisCommandArgument,
    ])[]
  | readonly NodeRedisCommandArgument[]
  | Record<string, NodeRedisCommandArgument>

/** The scan iterators' options: the scan command's, and where to start. */
export type NodeRedisScanIteratorOptions = {
  cursor?: string
  MATCH?: string
  COUNT?: number
  /** `scanIterator()` only. */
  TYPE?: string
}

/** `expire()`'s optional mode. */
export type NodeRedisExpireMode = 'NX' | 'XX' | 'GT' | 'LT'

/** `zAdd()` options, emitted as node-redis emits them. */
export type NodeRedisZAddOptions = {
  condition?: 'NX' | 'XX'
  NX?: boolean
  XX?: boolean
  comparison?: 'LT' | 'GT'
  LT?: boolean
  GT?: boolean
  CH?: boolean
}

/** A weighted source key for `zUnionStore()`. */
export type NodeRedisZKeyAndWeight = {
  key: NodeRedisCommandArgument
  weight: number
}

/** `zUnionStore()`'s source keys: plain or weighted, one or an array. */
export type NodeRedisZKeys =
  | NodeRedisVariadicArgument
  | NodeRedisZKeyAndWeight
  | readonly NodeRedisZKeyAndWeight[]

/**
 * Creates an in-memory node-redis-shaped client (standalone) or cluster client.
 * Pass `{ cluster: { masters } }` for a {@link NodeRedisMockCluster}; otherwise
 * a {@link NodeRedisMockClient} backed by a single in-memory pipeline.
 */
export function createNodeRedisMock(
  options: CreateNodeRedisMockClusterOptions,
): Promise<NodeRedisMockCluster>
export function createNodeRedisMock(
  options?: CreateNodeRedisMockStandaloneOptions,
): Promise<NodeRedisMockClient>
export function createNodeRedisMock(
  options?: CreateNodeRedisMockOptions,
): Promise<NodeRedisMockClient | NodeRedisMockCluster>
export async function createNodeRedisMock(
  options: CreateNodeRedisMockOptions = {},
): Promise<NodeRedisMockClient | NodeRedisMockCluster> {
  // node-redis' error classes are resolved by each client's constructor (see
  // redisErrors()), so every construction path — this factory or a direct
  // `new`/`create()` — gets the real WatchError/ErrorReply/ClientClosedError.
  const { compatibility, enableDebugCommand, randomSeed, clock } = options
  if (options.cluster) {
    return NodeRedisMockCluster.create(
      options.cluster,
      {
        RESP: options.RESP,
        socket: options.socket,
        commandOptions: options.commandOptions,
      },
      compatibility,
      enableDebugCommand,
      randomSeed,
      clock,
    )
  }
  const { state, executor } = createBackend({
    databaseCount: options.databaseCount,
    enableDebugCommand,
    compatibility,
    randomSeed,
    clock: clock?.serverClock,
  }).nodes[0]
  return new NodeRedisMockClient({
    state,
    executor,
    ownsState: true,
    RESP: options.RESP,
    socket: options.socket,
    commandOptions: options.commandOptions,
  })
}

type FacadeBackend = {
  state: RedisServerState
  executor: CommandExecutor
}

/** How a facade runs a command. */
type RunOptions = {
  /** node-redis' `parser.firstKey`, for cluster routing. */
  firstKey?: NodeRedisCommandArgument
  /** Whether a replica may serve it, on a cluster with `useReplicas`. */
  isReadonly?: boolean
  /** Default: the client's own. */
  commandOptions?: NodeRedisCommandOptions
  /** On a cluster, the node to run it on instead of the one of its keys. */
  client?: NodeRedisMockClient
}

/** Decodes a command's reply under the options it ran with. */
type ReplyReader = (
  value: RedisValue,
  parser: NodeRedisCommandParser,
  options: NodeRedisCommandOptions | undefined,
) => unknown

/**
 * Shared command-method surface implemented by both the standalone client and
 * the cluster client. Standalone runs every command on its own session; the
 * cluster routes by slot to the owning node's session — but the curated method
 * bodies are identical, so they live in this base and dispatch through the
 * abstract {@link CommandRunner.run}.
 *
 * Extends `EventEmitter` because a real node-redis client is one: `on`/`once`/
 * `off` (and the rest of the emitter surface) come for free on both clients.
 */
abstract class CommandRunner extends EventEmitter {
  /**
   * Whether this client has been torn down. Shared by both clients, but they
   * act on it differently: the standalone one refuses every later call, while
   * a real `RedisCluster` closes idempotently (see
   * {@link NodeRedisMockCluster.quit}).
   */
  protected closed = false

  /**
   * node-redis' `_self`: this client, from a {@link view} of it too. What runs
   * on it ignores the options of the view.
   */
  protected readonly _self = this

  /** node-redis' `_commandOptions`; a {@link view} overrides them. */
  protected commandOptions?: NodeRedisCommandOptions

  /** node-redis' `_forceMaster`: a {@link view} no replica serves. */
  protected readonly masterOnly: boolean = false

  constructor(commandOptions?: NodeRedisCommandOptions) {
    super()
    this.commandOptions = commandOptions
    // First need of node-redis' error classes: resolve them before this client
    // can run, decode or close anything. Not at import — see redisErrors().
    redisErrors()
    CommandRunner.installNodeRedisCommands()
  }

  private static nodeRedisCommandsInstalled = false

  /**
   * Give both facades and their `multi()` node-redis' own command methods —
   * every `COMMANDS` entry of the installed node-redis (5 or 6), in both
   * spellings (`hDel`, `HDEL`). Each runs `parseCommand` on node-redis' parser
   * and the reply through that command's `transformReply` for the client's
   * configured `RESP`, as `RedisClient#createCommand` does, so arguments,
   * reply shapes and the errors of malformed arguments are node-redis' own.
   *
   * The curated methods below then only serve what node-redis' signature has
   * no room for (see {@link nodeRedisForm}), and a `redis` whose commands
   * cannot be loaded (node-redis 4, or none installed).
   */
  private static installNodeRedisCommands(): void {
    if (CommandRunner.nodeRedisCommandsInstalled) {
      return
    }
    CommandRunner.nodeRedisCommandsInstalled = true
    const set = nodeRedisCommandSet(requireRedis())
    if (!set) {
      return
    }
    for (const [name, command] of Object.entries(set.commands)) {
      const curated = curatedMethod(CommandRunner.prototype, name)
      Object.defineProperty(CommandRunner.prototype, name, {
        configurable: true,
        writable: true,
        value: async function (this: CommandRunner, ...args: unknown[]) {
          const form = curated ? nodeRedisForm(name, args) : args
          return form
            ? this.runNodeRedisCommand(set, command, form)
            : curated?.apply(this, args)
        },
      })
    }
  }

  private async runNodeRedisCommand(
    set: NodeRedisCommandSet,
    command: NodeRedisCommandDefinition,
    args: unknown[],
  ): Promise<unknown> {
    const parser = parseNodeRedisCommand(set, command, args)
    const transform = transformReplyFor(command, this.nodeRedisResp)
    return this.dispatch(
      parser,
      this.masterOnly ? false : command.IS_READ_ONLY,
      this.commandOptions,
      (value, { preserve }, options) => {
        const reply = this.decode(value, options)
        return transform
          ? transform(reply, preserve, options?.typeMapping)
          : reply
      },
    )
  }

  /** Run a parsed command and `read` its reply; a cluster may use several nodes. */
  protected async dispatch(
    parser: NodeRedisCommandParser,
    isReadonly: boolean | undefined,
    options: NodeRedisCommandOptions | undefined,
    read: ReplyReader,
  ): Promise<unknown> {
    const { redisArgs, firstKey } = parser
    const value = await this.run(redisArgs, {
      firstKey,
      isReadonly,
      commandOptions: options,
    })
    return read(value, parser, options)
  }

  /**
   * node-redis' `withCommandOptions()` "proxy": this client, with other
   * command options. Everything else, its state included, is this client's.
   */
  protected view(options: NodeRedisCommandOptions | undefined): this {
    return this.overlay('commandOptions', options)
  }

  /** This client with another `value` of one property. */
  protected overlay(property: string, value: unknown): this {
    return new Proxy(this, {
      get: (target, name, receiver) =>
        name === property ? value : Reflect.get(target, name, receiver),
      set: (target, name, value) => Reflect.set(target, name, value),
    })
  }

  /**
   * This client with `options` over its command options, or on a cluster in
   * place of them, as in node-redis.
   */
  withCommandOptions(options: NodeRedisCommandOptions): this {
    return this.view({ ...this.commandOptions, ...options })
  }

  /**
   * This client with replies decoded per `typeMapping`, node-redis'
   * `{ [RESP_TYPES.BLOB_STRING]: Buffer }`. Needs node-redis 5 or later, the
   * versions that have it.
   */
  withTypeMapping(typeMapping: NodeRedisTypeMapping): this {
    return this.view({ ...this.commandOptions, typeMapping })
  }

  /**
   * Execute one already-tokenised command and return its decoded reply.
   * Implementations pick the session (standalone: the only one; cluster: the
   * slot owner for the command's keys).
   */
  protected abstract run(
    args: NodeRedisCommandArgument[],
    options?: RunOptions,
  ): Promise<RedisValue>

  /**
   * The `RESP` the client was configured with, which picks each command's
   * `transformReply` — node-redis binds it when it builds the client, so a
   * later `HELLO` changes how replies decode, not which transform runs.
   */
  protected abstract get nodeRedisResp(): NodeRedisRespVersion

  /**
   * RESP version this client's replies decode under — what every
   * protocol-dependent shape keys off (map, map-pairs, flat-pairs, double,
   * big-number, boolean). `HELLO` switches it mid-connection, so it is read per
   * reply rather than fixed at construction.
   */
  protected abstract get respVersion(): RespVersion

  /** The served profile, which spells a RESP2 `double` (#451). */
  protected abstract get profile(): CompatibilityProfile

  /** Decode a reply the way the generic `sendCommand()` escape hatch does. */
  protected decode(
    value: RedisValue,
    options: NodeRedisCommandOptions | undefined,
  ): NodeRedisReply {
    return decodeReply(
      value,
      this.respVersion,
      this.profile,
      options?.typeMapping,
    )
  }

  /**
   * Emit an error event from outside any call. One nobody listens for still
   * surfaces as an uncaught exception, as node-redis' does, but cannot cut
   * short the handling of the lost connection it reports.
   */
  protected emitError(name: string, ...args: unknown[]): void {
    try {
      this.emit(name, ...args)
    } catch (err) {
      queueMicrotask(() => {
        throw err
      })
    }
  }

  /** Whether the client is open: node-redis' `isOpen` getter. */
  get isOpen(): boolean {
    return !this.closed
  }

  // --- strings -------------------------------------------------------------

  async get(key: string): Promise<string | null> {
    return asStringOrNull(await this.run(['GET', key]))
  }

  /**
   * SET with node-redis' `options` object (`{ expiration: { type: 'EX',
   * value } }`, the legacy `EX` / `PX` / … / `KEEPTTL` keys, `condition` /
   * `NX` / `XX`, `GET`), emitted in node-redis' order. Raw trailing arguments
   * (`set(key, value, 'EX', '10')`) are still appended as given.
   */
  set(
    key: NodeRedisCommandArgument,
    value: NodeRedisCommandArgument | number,
    options?: NodeRedisSetOptions,
  ): Promise<string | null>
  set(
    key: NodeRedisCommandArgument,
    value: NodeRedisCommandArgument | number,
    ...rest: NodeRedisCommandArgument[]
  ): Promise<string | null>
  async set(
    key: NodeRedisCommandArgument,
    value: NodeRedisCommandArgument | number,
    ...rest: (NodeRedisCommandArgument | NodeRedisSetOptions | undefined)[]
  ): Promise<string | null> {
    return asStringOrNull(await this.run(setArguments(key, value, rest)))
  }

  async del(...keys: NodeRedisVariadicArgument[]): Promise<number> {
    return asNumber(await this.run(['DEL', ...variadicArguments(keys)]))
  }

  /**
   * MSET from `[key, value]` tuples, a flat `[k, v, k, v]` list or an object,
   * as node-redis takes it (an empty list throws `empty toSet Argument`).
   */
  async mSet(toSet: NodeRedisMSetArguments): Promise<string> {
    return asString(await this.run(['MSET', ...mSetArguments(toSet)]))
  }

  async exists(...keys: NodeRedisVariadicArgument[]): Promise<number> {
    return asNumber(await this.run(['EXISTS', ...variadicArguments(keys)]))
  }

  async incr(key: string): Promise<number> {
    return asNumber(await this.run(['INCR', key]))
  }

  async expire(
    key: NodeRedisCommandArgument,
    seconds: number,
    mode?: NodeRedisExpireMode,
  ): Promise<number> {
    // node-redis' EXPIRE has no transformReply — it passes the raw 0/1 integer
    // through as a number (not a boolean).
    const args = ['EXPIRE', key, String(seconds)]
    if (mode) {
      args.push(mode)
    }
    return asNumber(await this.run(args))
  }

  async ttl(key: string): Promise<number> {
    return asNumber(await this.run(['TTL', key]))
  }

  // --- hashes --------------------------------------------------------------

  /**
   * HSET of one `field, value` pair, or of many as node-redis takes them: an
   * object, a `Map`, or `[field, value]` tuples / a flat list.
   */
  hSet(
    key: NodeRedisCommandArgument,
    field: NodeRedisHashValue,
    value: NodeRedisHashValue,
  ): Promise<number>
  hSet(
    key: NodeRedisCommandArgument,
    fields: NodeRedisHashFields,
  ): Promise<number>
  async hSet(
    key: NodeRedisCommandArgument,
    fields: NodeRedisHashValue | NodeRedisHashFields,
    value?: NodeRedisHashValue,
  ): Promise<number> {
    return asNumber(
      await this.run(['HSET', key, ...hashFieldArguments(fields, value)]),
    )
  }

  async hGet(key: string, field: string): Promise<string | null> {
    return asStringOrNull(await this.run(['HGET', key, field]))
  }

  async hGetAll(key: string): Promise<{ [field: string]: string }> {
    const value = await this.run(['HGETALL', key])
    // Deliberately *not* `decodeReply`: node-redis' own `hGetAll`
    // transformReply assembles the object itself, from the RESP2 flat array as
    // readily as from the RESP3 map, so the curated method is an object on both
    // protocols where the raw `sendCommand` path follows the protocol (#414).
    return decodeMapReply(value, this.respVersion) as {
      [field: string]: string
    }
  }

  // --- lists ---------------------------------------------------------------

  async lPush(
    key: NodeRedisCommandArgument,
    ...elements: NodeRedisVariadicArgument[]
  ): Promise<number> {
    return asNumber(
      await this.run(['LPUSH', key, ...variadicArguments(elements)]),
    )
  }

  async rPush(
    key: NodeRedisCommandArgument,
    ...elements: NodeRedisVariadicArgument[]
  ): Promise<number> {
    return asNumber(
      await this.run(['RPUSH', key, ...variadicArguments(elements)]),
    )
  }

  async lRange(key: string, start: number, stop: number): Promise<string[]> {
    return asStringArray(
      await this.run(['LRANGE', key, String(start), String(stop)]),
    )
  }

  // --- sets ----------------------------------------------------------------

  async sAdd(
    key: NodeRedisCommandArgument,
    ...members: NodeRedisVariadicArgument[]
  ): Promise<number> {
    return asNumber(
      await this.run(['SADD', key, ...variadicArguments(members)]),
    )
  }

  async sMembers(key: string): Promise<string[]> {
    return asStringArray(await this.run(['SMEMBERS', key]))
  }

  // --- sorted sets ---------------------------------------------------------

  /**
   * ZADD with node-redis' options (`condition` / `NX` / `XX`, `comparison` /
   * `LT` / `GT`, `CH`) ahead of the members; an infinite score goes out as
   * `+inf` / `-inf`.
   */
  async zAdd(
    key: NodeRedisCommandArgument,
    members: NodeRedisZMember | readonly NodeRedisZMember[],
    options?: NodeRedisZAddOptions,
  ): Promise<number> {
    const list: readonly NodeRedisZMember[] = Array.isArray(members)
      ? members
      : [members as NodeRedisZMember]
    const args: NodeRedisCommandArgument[] = [
      'ZADD',
      key,
      ...zAddOptionArguments(options),
    ]
    for (const { score, value } of list) {
      args.push(doubleArgument(score), value)
    }
    return asNumber(await this.run(args))
  }

  /**
   * ZRANGE with node-redis' signature: `min` / `max` are indexes, scores or
   * lex bounds depending on `BY`, and the options are appended exactly as
   * node-redis' `zRangeArgument` appends them — `BY` (only `'SCORE'` / `'LEX'`
   * add anything), then `REV`, then `LIMIT offset count` — so the server sees
   * the argument list a real client sends and answers, or rejects, it the
   * same way.
   */
  async zRange(
    key: NodeRedisCommandArgument,
    min: NodeRedisCommandArgument | number,
    max: NodeRedisCommandArgument | number,
    options?: NodeRedisZRangeOptions,
  ): Promise<string[]> {
    return asStringArray(
      await this.run(['ZRANGE', key, ...zRangeArguments(min, max, options)]),
    )
  }

  /**
   * {@link zRange} plus `WITHSCORES`, as `{ value, score }` members. node-redis'
   * `transformSortedSetReply` builds the same objects at both protocols — it
   * parses the RESP2 score string like `transformDoubleReply` (`inf` →
   * `Infinity`) and takes the RESP3 double as is — so the method is
   * protocol-independent.
   */
  async zRangeWithScores(
    key: NodeRedisCommandArgument,
    min: NodeRedisCommandArgument | number,
    max: NodeRedisCommandArgument | number,
    options?: NodeRedisZRangeOptions,
  ): Promise<NodeRedisZMember[]> {
    return decodeSortedSetReply(
      await this.run([
        'ZRANGE',
        key,
        ...zRangeArguments(min, max, options),
        'WITHSCORES',
      ]),
      this.respVersion,
      this.profile,
    )
  }

  /**
   * ZUNIONSTORE with node-redis' key forms — one key or an array, plain or
   * `{ key, weight }` (which adds `WEIGHTS`) — and `{ AGGREGATE }`.
   */
  async zUnionStore(
    destination: NodeRedisCommandArgument,
    keys: NodeRedisZKeys,
    options?: { AGGREGATE?: 'SUM' | 'MIN' | 'MAX' },
  ): Promise<number> {
    const args = ['ZUNIONSTORE', destination, ...zKeysArguments(keys)]
    if (options?.AGGREGATE) {
      args.push('AGGREGATE', options.AGGREGATE)
    }
    return asNumber(await this.run(args))
  }

  // --- pub/sub -------------------------------------------------------------

  async publish(channel: string, message: string): Promise<number> {
    return asNumber(await this.run(['PUBLISH', channel, message]))
  }

  // --- scripting -----------------------------------------------------------

  /**
   * EVAL with node-redis' options shape. The declared `keys` — not the script
   * text — are the command's routing keys, which is exactly what the executor's
   * plan reports.
   */
  async eval(
    script: string,
    options: { keys?: string[]; arguments?: string[] } = {},
  ): Promise<NodeRedisReply> {
    const keys = options.keys ?? []
    const args = options.arguments ?? []
    const value = await this.run([
      'EVAL',
      script,
      String(keys.length),
      ...keys,
      ...args,
    ])
    return this.decode(value, this.commandOptions)
  }
}

/**
 * The node-redis command methods a facade takes from the installed node-redis
 * (see `CommandRunner.installNodeRedisCommands`), minus the `Own` names it
 * defines itself. Typed loosely, since node-redis' own per-command signatures
 * live in `redis`, an optional peer: cast the facade to `RedisClientType` /
 * `RedisClusterType` for those, as the integration tests do. At runtime a
 * method exists only when the installed node-redis (5 or 6) defines it.
 */
export type NodeRedisCommandMethods<Own extends PropertyKey, R> = {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any -- node-redis' signatures, see above
  [K in Exclude<NodeRedisCommandName, Own>]: (...args: any[]) => R
}

/** The curated command methods both facades define themselves. */
type CuratedCommandName = keyof CommandRunner

/** The curated command methods of both facades' `multi()`. */
type CuratedMultiCommandName = 'get' | 'set' | 'del' | 'incr' | 'hSet' | 'hGet'

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- node-redis' replies, see NodeRedisCommandMethods
type NodeRedisReplyPromise = Promise<any>

// The generated methods, merged into each facade class (declaration merging
// is how a class types members it installs at runtime).
/* eslint-disable @typescript-eslint/no-unsafe-declaration-merging, @typescript-eslint/no-empty-object-type */
export interface NodeRedisMockClient extends NodeRedisCommandMethods<
  CuratedCommandName,
  NodeRedisReplyPromise
> {}
export interface NodeRedisMockCluster extends NodeRedisCommandMethods<
  CuratedCommandName,
  NodeRedisReplyPromise
> {}
export interface NodeRedisMockMulti extends NodeRedisCommandMethods<
  CuratedMultiCommandName,
  NodeRedisMockMulti
> {}
export interface NodeRedisMockClusterMulti extends NodeRedisCommandMethods<
  CuratedMultiCommandName,
  NodeRedisMockClusterMulti
> {}
/* eslint-enable @typescript-eslint/no-unsafe-declaration-merging, @typescript-eslint/no-empty-object-type */

export type NodeRedisMockClientInit = FacadeBackend &
  NodeRedisMockClientOptions & {
    database?: number
    /** True only for the client that created the state — it owns its teardown. */
    ownsState?: boolean
    /** Connect in `READONLY` mode, see {@link NodeRedisMockClientOverrides}. */
    readonly?: boolean
  }

/**
 * Standalone in-memory node-redis facade. Drives one {@link ClientSession}
 * against a single keyspace; pub/sub uses a *dedicated* session that drains
 * pushes off {@link ClientSession.readPushes}, mirroring node-redis' rule that a
 * subscribed connection is reserved for pub/sub.
 */
// eslint-disable-next-line @typescript-eslint/no-unsafe-declaration-merging -- see NodeRedisCommandMethods
export class NodeRedisMockClient extends CommandRunner {
  private readonly backend: FacadeBackend
  /** The configured `database` — what `duplicate()` copies. */
  private readonly database?: number
  /**
   * node-redis' `#selectedDB`: the configured database until `select()` (or a
   * transaction's `select()`) moves it, and what a re-opened connection
   * selects again.
   */
  private selectedDatabase?: number
  private readonly ownsState: boolean
  private readonly socketOptions: NodeRedisMockClientOptions['socket']
  private readonly connectReadonly: boolean
  /** The `RESP` this client was configured with — what `duplicate()` copies. */
  private readonly resp: NodeRedisRespVersion
  /** Replaced by a fresh one each time {@link connect} re-opens the client. */
  private session: ClientSession
  /**
   * Serializes commands on this client the way a real single node-redis
   * connection does, so a concurrent (un-awaited) call cannot interleave between
   * the MULTI and EXEC of a transaction sharing {@link session}.
   */
  private commandLock: Promise<unknown> = Promise.resolve()
  /** Dedicated session + push-reader loop, created lazily on first subscribe. */
  private pubsub?: {
    session: ClientSession
    abort: AbortController
    /** The push-draining loop; awaited on teardown so nothing dangles. */
    drained: Promise<void>
  }
  /**
   * The registered pub/sub listeners, per channel and per pattern. They belong
   * to the client, not to a connection: like node-redis' `PubSub.listeners`
   * they survive `quit()` / `destroy()` / `disconnect()`, and {@link connect}
   * re-subscribes them on the new connection before `'ready'` (#600).
   */
  private readonly channelListeners = new Map<string, PubSubListeners>()
  private readonly patternListeners = new Map<string, PubSubListeners>()
  private readonly shardListeners = new Map<string, PubSubListeners>()
  /**
   * Set synchronously by `destroy()` (and so `disconnect()`), which — unlike
   * `quit()` — flush instead of draining. Every unit of work not yet answered,
   * queued or already executing, rejects with this (see {@link flushable}).
   */
  private flushPendingWith?: () => Error
  /**
   * Present exactly while a graceful `quit()` is draining. This is the
   * "closing" state, as distinct from closed: new work is refused, but a
   * forced close may still escalate — it calls this to reject the quit().
   */
  private rejectPendingQuit?: (err: Error) => void
  /** Guards {@link teardown}; see its note on why {@link closed} cannot. */
  private tornDown = false
  /** Settles once the last {@link teardown} has released everything. Never rejects. */
  private teardownDone: Promise<void> = Promise.resolve()
  /** Settles once the last graceful {@link quit} (`'end'` included) is over. Never rejects. */
  private quitDone: Promise<void> = Promise.resolve()
  /** Present while a {@link connect} or {@link reconnect} re-opens the client. */
  private reopening?: Promise<this>
  /** Commands with an `abortSignal` issued while the client (re)connects. */
  private waitingToWrite: (() => void)[] = []
  /** Whether the connect-time handshake is done. */
  private handshaken = true
  /** The connection commands issued now are written to. */
  private connection = new FacadeConnection()
  /** Pub/sub calls made while closed wait on it; see {@link untilReopened}. */
  private reopened?: { promise: Promise<void>; resolve: () => void }
  /**
   * Bumped by every `quit()` / `destroy()`, so a re-open that a close
   * overtook (closed again before its turn came) knows to give up.
   */
  private closeCount = 0
  /**
   * node-redis' `socketEpoch`: bumped on each (re)connect. {@link watch}
   * records the epoch it ran in, and a transaction executed after a reconnect
   * throws `WatchError('Client reconnected after WATCH')`, since the server
   * forgot the WATCH with the old connection.
   */
  private socketEpoch = 1
  private watchEpoch?: number

  constructor(init: NodeRedisMockClientInit) {
    super(init.commandOptions)
    this.backend = {
      state: init.state,
      executor: init.executor,
    }
    this.connectReadonly = init.readonly ?? false
    this.database = init.database
    this.selectedDatabase = init.database
    this.ownsState = init.ownsState ?? false
    this.resp = init.RESP ?? nodeRedisDefaultResp()
    this.socketOptions = init.socket
    this.session = this.openSession()
    // node-redis emits 'connect' then 'ready' once the handshake completes.
    queueMicrotask(() => {
      this.emit('connect')
      this.emit('ready')
    })
  }

  /**
   * node-redis clients require an explicit connect(); on an open client it is a
   * no-op here (real node-redis rejects `Socket already opened`).
   *
   * On a closed client it re-opens, as real node-redis does (#440): a fresh
   * connection to the same server — the keyspace is untouched, the selected
   * database and protocol are the configured ones — then `'connect'` and
   * `'ready'`, and the next close emits `'end'` again. Like the real client the
   * client counts as open as soon as connect() is called, so commands issued
   * right after it (without awaiting) run on the new connection. Called while a
   * `quit()` is still draining, it waits for that close to finish first.
   *
   * Like node-redis' `RedisCommandsQueue.resubscribe()`, the channels and
   * patterns that still have listeners are subscribed again on the new
   * connection — one `SUBSCRIBE` and one `PSUBSCRIBE` — before `'ready'` (#600).
   *
   * When the server refuses the handshake, connect() rejects and the client is
   * closed, as node-redis' with `reconnectStrategy: false` (by default the real
   * client retries for ever). One difference: commands issued while that
   * connect() runs all reject with its error here. The real client writes them
   * in one batch with the handshake, so the server still answers those that do
   * not block.
   */
  async connect(): Promise<this> {
    if (!this.closed) {
      return this.reopening ?? this
    }
    this.closed = false
    this.handshaken = false
    this.connection = new FacadeConnection()
    const closeCount = this.closeCount
    const closing = Promise.all([this.quitDone, this.teardownDone])
    const reopening = this.runExclusive(async () => {
      await closing
      if (this.closeCount !== closeCount) {
        // Closed again before the re-open got its turn.
        throw clientClosedError()
      }
      try {
        await this.reopen()
      } catch (err) {
        if (this.closeCount === closeCount) {
          await this.failReopen(err as Error)
          throw err
        }
      }
      if (this.closeCount !== closeCount) {
        // Closed while the handshake ran.
        throw clientClosedError()
      }
      return this
    })
    this.reopening = reopening
    try {
      return await reopening
    } finally {
      this.writeWaiting()
      if (this.reopening === reopening) {
        this.reopening = undefined
      }
    }
  }

  /**
   * Close after a refused handshake; what was issued meanwhile rejects with it
   * (for non-blocking commands a divergence, see {@link connect}).
   */
  private async failReopen(err: Error): Promise<void> {
    this.closed = true
    this.closeCount += 1
    this.flushPendingWith = () => err
    await this.teardown()
    this.emit('error', err)
  }

  /**
   * The connect-time handshake: a fresh session, `'connect'`, the SELECT of the
   * remembered database (one a `multi().select()` left may be refused), the
   * re-subscribe of every channel and pattern that still has a listener, then
   * `'ready'`.
   */
  private async reopen(): Promise<void> {
    if (this.ownsState) {
      this.backend.state.reopen()
    }
    this.session = this.openSession(0)
    this.tornDown = false
    this.flushPendingWith = undefined
    this.socketEpoch += 1
    this.emit('connect')
    this.writeWaiting()
    if (this.selectedDatabase) {
      this.decode(
        await runOnSession(this.session, [
          'SELECT',
          String(this.selectedDatabase),
        ]),
        undefined,
      )
    }
    await this.resubscribe()
    if (!this.closed) {
      this.handshaken = true
      this.emit('ready')
      const waiting = this.reopened
      this.reopened = undefined
      waiting?.resolve()
    }
  }

  /**
   * The server closed `connection`: `QUIT` or `SHUTDOWN` sent as a plain
   * command, a `CLIENT KILL`, a `POST`. Its sessions go at once; the client
   * finds out a moment later ({@link onConnectionLost}), as it would from a
   * socket.
   */
  private connectionLost(connection: FacadeConnection): void {
    const error = socketClosedError()
    connection.close(error, () => this.onConnectionLost(connection, error))
    void this.closeSessions()?.catch(noop)
  }

  /**
   * node-redis' `#onSocketError`: `'error'`, then either `'reconnecting'` and a
   * new connection or, when the `reconnectStrategy` gives up, a closed client
   * and `'error'` again (never `'end'`). Checked with node-redis 4.7.1, 5.12.5
   * and 6.0.0.
   */
  private onConnectionLost(
    connection: FacadeConnection,
    error: Error,
  ): Error | undefined {
    if (this.closed || this.connection !== connection) {
      // Closed, or closed and re-opened, before the client saw it.
      return this.flushPendingWith?.()
    }
    // From here on a command waits for the next connection, a listener's too.
    const next = new FacadeConnection()
    this.connection = next
    this.handshaken = false
    this.reconnect(next)
    this.emitError('error', error)
    if (this.closed) {
      // Closed by a listener: what was issued has no connection left to run on.
      this.flushPendingWith ??= () => error
      return this.flushPendingWith()
    }
    // What was lost rejects with `error` from here on, even when the strategy
    // closes the client: node-redis flushes it before it asks the strategy.
    const reconnects = shouldReconnect(
      this.socketOptions?.reconnectStrategy,
      error,
      err => this.emitError('error', err),
    )
    if (this.connection !== next) {
      return undefined
    }
    if (reconnects) {
      this.emit('reconnecting')
      return undefined
    }
    if (this.closed) {
      return undefined
    }
    this.closed = true
    this.closeCount += 1
    this.flushPendingWith = () => error
    void this.teardown().catch(err => this.emitError('error', err))
    this.emitError('error', error)
    return undefined
  }

  /**
   * Re-open on `connection` after losing the last one, behind what was issued
   * there and ahead of what is issued from now on; skipped when it turns out
   * the client gave up or was destroyed. A `quit()` meanwhile still lets what
   * was issued run. The keyspace is that of the same server, which also
   * goes on after a `SHUTDOWN`, so the first attempt succeeds.
   */
  private reconnect(connection: FacadeConnection): void {
    const reopening = this.runExclusive(async () => {
      // The verdict of the `reconnectStrategy` and the rejections of what was
      // lost come before 'connect'.
      await new Promise(resolve => setImmediate(resolve))
      this.throwIfFlushed()
      try {
        await this.reopen()
      } catch (err) {
        if (!this.closed && this.connection === connection) {
          await this.failReopen(err as Error)
        }
        throw err
      }
      return this
    })
    this.reopening = reopening
    const done = () => {
      this.writeWaiting()
      if (this.reopening === reopening) {
        this.reopening = undefined
      }
    }
    reopening.then(done, done)
  }

  /**
   * node-redis writes the commands that wait for a connection along with its
   * handshake, right after `'connect'`; those issued during the handshake
   * follow once it is over.
   */
  private writeWaiting(): void {
    const waiting = this.waitingToWrite
    this.waitingToWrite = []
    for (const write of waiting) {
      write()
    }
  }

  /**
   * Settles once the next {@link connect} has re-opened the client. node-redis
   * queues a pub/sub command issued on a closed client (no `ClientClosedError`,
   * unlike every other command) and writes it after the re-subscribe, so
   * {@link subscribeTo} / {@link unsubscribeFrom} wait on this, then run (#490).
   * Nothing holds the event loop: never re-opened, they just stay pending.
   */
  private untilReopened(): Promise<void> {
    if (!this.reopened) {
      let resolve!: () => void
      const promise = new Promise<void>(done => {
        resolve = done
      })
      this.reopened = { promise, resolve }
    }
    return this.reopened.promise
  }

  /**
   * node-redis' `PubSub.resubscribe()`: one command per listener kind, and one
   * per shard channel, whose slots may differ. Shard channels whose slot moved
   * to another node are dropped and handed to the cluster client
   * (`'__MOVED'`), which subscribes them there.
   */
  private async resubscribe(): Promise<void> {
    const kinds = [
      ['subscribe', this.channelListeners],
      ['psubscribe', this.patternListeners],
    ] as const
    for (const [command, listeners] of kinds) {
      this.throwIfFlushed()
      if (listeners.size === 0) {
        continue
      }
      const pubsub = this.ensurePubSub()
      await runOnSession(pubsub.session, [command, ...listeners.keys()])
    }
    const moved = new Map<string, PubSubListeners>()
    for (const [channel, listeners] of this.shardListeners) {
      this.throwIfFlushed()
      const { session } = this.ensurePubSub()
      const reply = await runOnSession(session, ['ssubscribe', channel])
      if (reply.kind === 'error' && reply.code === 'MOVED') {
        this.shardListeners.delete(channel)
        moved.set(channel, listeners)
      }
    }
    if (moved.size > 0) {
      this.emit('__MOVED', moved)
    }
  }

  private openSession(database = this.selectedDatabase): ClientSession {
    const { connection } = this
    const session = new ClientSession({
      server: this.backend.state,
      executor: this.backend.executor,
      database,
      closeConnection: () => this.connectionLost(connection),
    })
    if (this.connectReadonly) {
      session.setClusterReadOnly(true)
    }
    // node-redis opens a RESP3 client with `HELLO 3` before anything else, and
    // a RESP2 one with no HELLO at all.
    session.setProtocolVersion(this.resp)
    return session
  }

  /**
   * A fresh, independent client over the **same** shared keyspace. Like
   * node-redis' `duplicate(overrides)`, it is returned synchronously and takes
   * this client's options — so its configured `RESP`, not whatever a `HELLO`
   * has since switched this connection to — unless `overrides` says otherwise.
   *
   * Real node-redis returns it unconnected (`isOpen` false until `connect()`);
   * the facade's is already open, and its `connect()` resolves at once, so
   * both `duplicate()` + `await connect()` and using it directly work.
   */
  duplicate(overrides: NodeRedisMockClientOverrides = {}): NodeRedisMockClient {
    return new NodeRedisMockClient({
      ...this.backend,
      database: this.database,
      // node-redis spreads `overrides` over its options, so an explicit
      // `RESP: undefined` drops the option and falls back to DEFAULT_RESP.
      RESP: 'RESP' in overrides ? overrides.RESP : this.resp,
      socket: 'socket' in overrides ? overrides.socket : this.socketOptions,
      commandOptions:
        'commandOptions' in overrides
          ? overrides.commandOptions
          : this.commandOptions,
      readonly:
        'readonly' in overrides ? overrides.readonly : this.connectReadonly,
    })
  }

  /**
   * Generic escape hatch for any command, decoded to a native JS reply, with
   * `options` over the client's command options.
   */
  async sendCommand(
    args: NodeRedisCommandArgument[],
    options?: NodeRedisCommandOptions,
  ): Promise<NodeRedisReply> {
    const merged = { ...this.commandOptions, ...options }
    return this.decode(await this.run(args, { commandOptions: merged }), merged)
  }

  /** node-redis' `isReady`: open, with the connect handshake done. */
  get isReady(): boolean {
    return !this.closed && this.handshaken
  }

  protected get respVersion(): RespVersion {
    return this.session.protocolVersion
  }

  protected get nodeRedisResp(): NodeRedisRespVersion {
    return this.resp
  }

  /**
   * node-redis' `select(db)`, a client method rather than a `COMMANDS` entry:
   * it resolves `undefined` (not `'OK'`) and remembers the database, so a
   * re-opened connection selects it again (`client/index.js` `SELECT`). One the
   * server refuses rejects and is not remembered (#712). A `duplicate()` still
   * takes the configured `database`, as node-redis'.
   */
  async select(db: number): Promise<void> {
    this.decode(await this.run(['SELECT', String(db)]), undefined)
    this.selectedDatabase = db
  }

  protected get profile(): CompatibilityProfile {
    return this.backend.state.profile
  }

  protected run(
    args: NodeRedisCommandArgument[],
    { commandOptions = this.commandOptions }: RunOptions = {},
  ): Promise<RedisValue> {
    // Open/closed is decided at *issue* time, the way a real client decides it
    // when it writes the command to the socket. A command issued before a close
    // is already in the queue and must not be retroactively killed by a close
    // that happens while it waits its turn — `quit()` drains those, and
    // `disconnect()`/`destroy()` flush them via `flushPendingWith`.
    this.assertOpen()
    return this.runAbortable(commandOptions?.abortSignal, () =>
      runOnSession(this.session, args),
    )
  }

  /**
   * {@link runIssued} for a command with an `abortSignal`. node-redis writes a
   * command on the `setImmediate` after the call, or while the client
   * (re)connects together with the handshake ({@link writeWaiting}): an abort
   * before that rejects at once and the command is not sent, a later one
   * changes nothing.
   */
  private runAbortable<T>(
    signal: AbortSignal | undefined,
    work: () => Promise<T>,
  ): Promise<T> {
    return this.abortable(signal, written => this.runIssued(work, written))
  }

  /**
   * Issue a command or a batch, all of whose units wait for `written`.
   * `onAbort` runs when it is dropped.
   */
  private abortable<T>(
    signal: AbortSignal | undefined,
    issue: (written?: Promise<boolean>) => Promise<T | undefined>,
    onAbort: () => void = noop,
  ): Promise<T> {
    if (!signal) {
      return issue() as Promise<T>
    }
    const { AbortError } = redisErrors()
    if (signal.aborted) {
      onAbort()
      return Promise.reject(new AbortError())
    }
    return new Promise<T>((resolve, reject) => {
      const abort = () => {
        onAbort()
        reject(new AbortError())
      }
      signal.addEventListener('abort', abort, { once: true })
      const written = new Promise<boolean>(settle => {
        const write = () => {
          signal.removeEventListener('abort', abort)
          settle(!signal.aborted)
        }
        if (this.handshaken) {
          setImmediate(write)
        } else {
          this.waitingToWrite.push(write)
        }
      })
      // It keeps its place among the client's commands meanwhile. An aborted
      // one has rejected already, so what it resolves to here is not seen.
      issue(written).then(value => resolve(value as T), reject)
    })
  }

  /**
   * Queue one unit of work on the command session, bound to the connection it
   * is issued on: when the server closes that one first, the unit rejects
   * instead of running on the next. With `written`, it waits for that when its
   * turn comes, and is skipped if it settles to false.
   */
  private runIssued<T>(
    work: () => Promise<T>,
    written?: Promise<boolean>,
  ): Promise<T | undefined> {
    const { connection } = this
    const run = () =>
      connection.run(() => this.flushable(() => this.followingProtocol(work)))
    return this.runExclusive(
      written ? async () => ((await written) ? run() : undefined) : run,
    )
  }

  /**
   * Run `work` on the command session and, if it moved that session's
   * protocol (a `HELLO` or a `RESET`), carry the new version over to a live
   * pub/sub session at once. A RESP3 node-redis client subscribes on its one
   * connection, so a `HELLO 2` sent while subscribed re-shapes that
   * connection too: real Redis then lists the subscriber at `resp=2`.
   */
  private async followingProtocol<T>(work: () => Promise<T>): Promise<T> {
    const before = this.session.protocolVersion
    try {
      return await work()
    } finally {
      if (this.pubsub && this.session.protocolVersion !== before) {
        this.syncPubSubProtocol(this.pubsub)
      }
    }
  }

  /**
   * Run one queued unit of work subject to a hard close. Real node-redis'
   * `#queue.flushAll(new DisconnectsClientError())` rejects every command it
   * has not yet answered — still queued, *or already on the wire* — so a unit
   * that has not started, or is still running when the flush lands, rejects
   * with the flush error whatever it would otherwise have produced. That also
   * covers a parked `BLPOP 0`: teardown's `session.close()` unblocks it, and
   * the internal abort must not leak out as a bare `AbortError`.
   */
  private async flushable<T>(work: () => Promise<T>): Promise<T> {
    this.throwIfFlushed()
    let result: T
    try {
      result = await work()
    } catch (err) {
      this.throwIfFlushed()
      throw err
    }
    this.throwIfFlushed()
    return result
  }

  private throwIfFlushed(): void {
    const flush = this.flushPendingWith
    if (flush) {
      throw flush()
    }
  }

  /** Run `fn` after any in-flight command/transaction on this client settles. */
  private runExclusive<T>(fn: () => Promise<T>): Promise<T> {
    const result = this.commandLock.then(fn, fn)
    this.commandLock = result.then(
      () => undefined,
      () => undefined,
    )
    return result
  }

  // --- pub/sub -------------------------------------------------------------

  /**
   * Subscribe `listener` to one channel or an array of them. As in node-redis,
   * one `SUBSCRIBE` carries the channels not yet subscribed, and a listener
   * added to already-subscribed channels sends no command. With `bufferMode` the
   * listener gets the message and the channel as `Buffer`s.
   */
  subscribe<T extends boolean = false>(
    channels: NodeRedisVariadicArgument,
    listener: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    return this.subscribeTo(
      'subscribe',
      this.channelListeners,
      channels,
      listener,
      bufferMode,
    )
  }

  pSubscribe<T extends boolean = false>(
    patterns: NodeRedisVariadicArgument,
    listener: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    return this.subscribeTo(
      'psubscribe',
      this.patternListeners,
      patterns,
      listener,
      bufferMode,
    )
  }

  /**
   * node-redis' `unsubscribe(channels?, listener?, bufferMode?)`: no channels
   * drops every channel; channels without a listener drop all of their
   * listeners; with a listener only that one goes, from those registered with
   * the same `bufferMode`, and only channels left without listeners are
   * unsubscribed (no command at all when every channel keeps one).
   */
  unsubscribe<T extends boolean = false>(
    channels?: NodeRedisVariadicArgument,
    listener?: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    return this.unsubscribeFrom(
      'unsubscribe',
      this.channelListeners,
      channels,
      listener,
      bufferMode,
    )
  }

  pUnsubscribe<T extends boolean = false>(
    patterns?: NodeRedisVariadicArgument,
    listener?: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    return this.unsubscribeFrom(
      'punsubscribe',
      this.patternListeners,
      patterns,
      listener,
      bufferMode,
    )
  }

  /**
   * Subscribe `listener` to shard channels (Redis 7.0+). On a cluster node a
   * channel of another node's slot rejects with its `MOVED`;
   * {@link NodeRedisMockCluster.sSubscribe} picks the node.
   */
  sSubscribe<T extends boolean = false>(
    channels: NodeRedisVariadicArgument,
    listener: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    return this.subscribeTo(
      'ssubscribe',
      this.shardListeners,
      channels,
      listener,
      bufferMode,
    )
  }

  sUnsubscribe<T extends boolean = false>(
    channels?: NodeRedisVariadicArgument,
    listener?: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    return this.unsubscribeFrom(
      'sunsubscribe',
      this.shardListeners,
      channels,
      listener,
      bufferMode,
    )
  }

  // node-redis' other spelling of each.
  readonly SUBSCRIBE = this.subscribe
  readonly UNSUBSCRIBE = this.unsubscribe
  readonly PSUBSCRIBE = this.pSubscribe
  readonly PUNSUBSCRIBE = this.pUnsubscribe
  readonly SSUBSCRIBE = this.sSubscribe
  readonly SUNSUBSCRIBE = this.sUnsubscribe

  /** node-redis' `isPubSubActive`: whether any listener is registered. */
  get isPubSubActive(): boolean {
    return (
      this.channelListeners.size +
        this.patternListeners.size +
        this.shardListeners.size >
      0
    )
  }

  private async subscribeTo<T extends boolean>(
    command: 'subscribe' | 'psubscribe' | 'ssubscribe',
    listeners: Map<string, PubSubListeners>,
    channels: NodeRedisVariadicArgument,
    listener: NodeRedisPubSubListener<T>,
    bufferMode: T | undefined,
  ): Promise<void> {
    const names = variadicArguments([channels]).map(pubSubName)
    const fresh = names.filter(name => !listeners.has(name))
    if (fresh.length > 0 && this.closed) {
      await this.untilReopened()
      return this.subscribeTo(
        command,
        listeners,
        channels,
        listener,
        bufferMode,
      )
    }
    // Registered before the command runs, so a message published right after
    // the subscribe lands reaches it; undone if the subscribe fails.
    const added = names.filter(name =>
      addListener(listeners, name, listener, bufferMode),
    )
    if (fresh.length === 0) {
      return
    }
    try {
      await this.issuePubSub(() => {
        const pubsub = this.ensurePubSub()
        this.syncPubSubProtocol(pubsub)
        return runPubSub(pubsub.session, [command, ...fresh])
      })
    } catch (err) {
      for (const name of added) {
        removeListener(listeners, name, listener, bufferMode)
      }
      throw err
    }
  }

  private async unsubscribeFrom<T extends boolean>(
    command: 'unsubscribe' | 'punsubscribe' | 'sunsubscribe',
    listeners: Map<string, PubSubListeners>,
    channels: NodeRedisVariadicArgument | undefined,
    listener: NodeRedisPubSubListener<T> | undefined,
    bufferMode: T | undefined,
  ): Promise<void> {
    const names =
      channels === undefined
        ? undefined
        : variadicArguments([channels]).map(pubSubName)
    let args: string[]
    let release: () => void
    if (names === undefined) {
      args = [command]
      release = () => listeners.clear()
    } else if (listener === undefined) {
      args = [command, ...names]
      release = () => names.forEach(name => listeners.delete(name))
    } else {
      args = [command]
      for (const name of names) {
        if (hasOtherListener(listeners.get(name), listener, bufferMode)) {
          continue
        }
        args.push(name)
      }
      release = () =>
        names.forEach(name =>
          removeListener(listeners, name, listener, bufferMode),
        )
      if (args.length === 1) {
        // Every channel keeps another listener: no command, as node-redis.
        release()
        return
      }
    }
    if (this.closed) {
      await this.untilReopened()
      return this.unsubscribeFrom(
        command,
        listeners,
        channels,
        listener,
        bufferMode,
      )
    }
    await this.issuePubSub(async () => {
      const { pubsub } = this
      if (!pubsub) {
        // Never subscribed on this connection: nothing to tell the server.
        return
      }
      this.syncPubSubProtocol(pubsub)
      await runPubSub(pubsub.session, args)
    })
    release()
  }

  /**
   * Issue a pub/sub command on the current connection. It has a session of its
   * own, so it does not queue behind the client's other commands, except while
   * the client (re)connects: then it runs after the re-subscribe, or rejects
   * like them when the client gives up.
   */
  private issuePubSub<T>(work: () => Promise<T>): Promise<T> {
    const { connection } = this
    const issue = () => connection.run(() => this.flushable(work))
    return this.reopening ? this.runExclusive(issue) : issue()
  }

  // --- transactions --------------------------------------------------------

  async watch(...keys: NodeRedisVariadicArgument[]): Promise<string> {
    const reply = asString(
      await this._self.run(['WATCH', ...variadicArguments(keys)]),
    )
    this.watchEpoch ??= this.socketEpoch
    return reply
  }

  async unwatch(): Promise<string> {
    const reply = asString(await this._self.run(['UNWATCH']))
    this.watchEpoch = undefined
    return reply
  }

  /** Begin a MULTI transaction. Commands are queued, then replayed on exec(). */
  multi(): NodeRedisMockMulti {
    return new NodeRedisMockMulti(
      {
        transaction: queued => this._executeMulti(queued),
        pipeline: queued => this._executePipeline(queued),
      },
      this.resp,
      this.commandOptions?.typeMapping,
    )
  }

  // --- scan iterators ------------------------------------------------------
  //
  // node-redis' own, over the command methods of the same name: each step
  // yields the whole batch of one reply, an empty one included.

  /** Iterate `SCAN`, one array of keys per reply. */
  scanIterator(
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<string[], void, undefined> {
    return scanPages(
      options?.cursor,
      cursor => this.scan(cursor, options),
      reply => reply.keys,
    )
  }

  /** Iterate `HSCAN`, one array of `{ field, value }` per reply. */
  hScanIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<{ field: string; value: string }[], void, undefined> {
    return scanPages(
      options?.cursor,
      cursor => this.hScan(key, cursor, options),
      reply => reply.entries,
    )
  }

  /**
   * Iterate `HSCAN`, one array of values per reply. Before node-redis 6.2 the
   * real one yields the fields, as {@link hScanNoValuesIterator}.
   */
  hScanValuesIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<string[], void, undefined> {
    return scanPages(
      options?.cursor,
      cursor => this.hScan(key, cursor, options),
      reply => reply.entries.map((entry: { value: string }) => entry.value),
    )
  }

  /** Iterate `HSCAN … NOVALUES`, one array of fields per reply. */
  hScanNoValuesIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<string[], void, undefined> {
    return scanPages(
      options?.cursor,
      cursor => this.hScanNoValues(key, cursor, options),
      reply => reply.fields,
    )
  }

  /** Iterate `SSCAN`, one array of members per reply. */
  sScanIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<string[], void, undefined> {
    return scanPages(
      options?.cursor,
      cursor => this.sScan(key, cursor, options),
      reply => reply.members,
    )
  }

  /** Iterate `ZSCAN`, one array of `{ value, score }` per reply. */
  zScanIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<NodeRedisZMember[], void, undefined> {
    return scanPages(
      options?.cursor,
      cursor => this.zScan(key, cursor, options),
      reply => reply.members,
    )
  }

  /**
   * Run `work` as one unit on this client's connection, behind everything
   * issued before it: how the cluster facade uses a node's client. `signal` is
   * the `abortSignal` of the command it runs.
   *
   * @internal
   */
  async _runOnConnection<T>(
    work: (session: ClientSession) => Promise<T>,
    signal?: AbortSignal,
  ): Promise<T> {
    this.assertOpen()
    return this.runAbortable(signal, () => work(this.session))
  }

  /**
   * node-redis' internal of the same name, which its cluster client calls on
   * the node's client too.
   *
   * @internal
   */
  async _executeMulti(
    queued: readonly NodeRedisCommandArgument[][],
  ): Promise<TransactionSpan> {
    // node-redis' `_executeMulti`: a transaction consumes the WATCH, and one
    // set before a reconnect cannot hold — the server dropped it.
    const watchEpoch = this.watchEpoch
    this.watchEpoch = undefined
    // Same issue-time gate as run(): a transaction handed to exec() before a
    // close drains with the rest of the queue.
    this.assertOpen()
    if (watchEpoch !== undefined && watchEpoch !== this.socketEpoch) {
      throw new (redisErrors().WatchError)('Client reconnected after WATCH')
    }
    const issue = (written?: Promise<boolean>) =>
      this.runIssued(async () => {
        const span = await runTransactionSpan(this.session, queued)
        const { value, queueError, encodeError } = span
        if (
          queueError === undefined &&
          encodeError === undefined &&
          (value.kind === 'array' || value.kind === 'set')
        ) {
          queued.forEach((args, index) => {
            if (value.items[index]?.kind !== 'error') {
              this.adoptSelect(args)
            }
          })
        }
        return span
      }, written)
    // Dropped, it never reached the server, whose WATCH still holds.
    return this.abortable(this.commandOptions?.abortSignal, issue, () => {
      this.watchEpoch ??= watchEpoch
    })
  }

  /**
   * node-redis' `_executePipeline`: the commands go out back to back without
   * MULTI, each a command of its own. A WATCH stays armed for the next
   * `exec()`. `around` wraps each command, for the cluster client.
   *
   * @internal
   */
  async _executePipeline(
    queued: readonly NodeRedisCommandArgument[][],
    around: <T>(session: ClientSession, run: () => Promise<T>) => Promise<T> = (
      _session,
      run,
    ) => run(),
  ): Promise<NodeRedisReply[]> {
    this.assertOpen()
    const { typeMapping, abortSignal } = this.commandOptions ?? {}
    return this.abortable(abortSignal, written =>
      issuePipeline(
        queued,
        run =>
          this.runIssued(
            () => around(this.session, () => run(this.session)),
            written,
          ),
        typeMapping,
        args => this.adoptSelect(args),
      ),
    )
  }

  /** A queued SELECT that succeeded is the database a reconnect selects. */
  private adoptSelect(args: readonly NodeRedisCommandArgument[]): void {
    if (String(args[0]).toUpperCase() === 'SELECT') {
      this.selectedDatabase = Number(args[1])
    }
  }

  // --- lifecycle -----------------------------------------------------------

  /**
   * Real node-redis rejects new work on a client that is closed *or closing*
   * (a `quit()` still draining) with `ClientClosedError` — so defensive
   * teardown that closes twice sees the same error here, and 'end' stays a
   * once-per-close signal.
   */
  private assertOpen(): void {
    if (this.closed) {
      throw clientClosedError()
    }
  }

  /**
   * node-redis 5+'s graceful close: `quit()`'s draining, resolving
   * `undefined` rather than `'OK'`.
   */
  async close(): Promise<void> {
    await this.quit()
  }

  /**
   * Graceful close. Real node-redis' `quit()` appends `QUIT` to the command
   * queue, so every command already issued runs to completion first — 2000
   * pending commands all resolve. Queueing the teardown through the same
   * {@link runExclusive} lock reproduces that: the lock is FIFO, so by the time
   * teardown runs, nothing issued before the `quit()` is left.
   *
   * While it drains the client is *closing*: new work is refused, but a forced
   * {@link destroy}/{@link disconnect} can still escalate and reject this.
   */
  async quit(): Promise<string> {
    this.assertOpen()
    // Claim the closed flag synchronously so commands issued *after* this point
    // are refused (assertOpen in run()) while the ones before it still drain.
    this.closed = true
    this.closeCount += 1
    const forced = new Promise<never>((_, reject) => {
      this.rejectPendingQuit = reject
    })
    const closing = (async () => {
      try {
        // A drain can block indefinitely (a BLPOP 0 ahead of it), so it races
        // the escalation rather than waiting on it.
        await Promise.race([this.runExclusive(async () => undefined), forced])
      } finally {
        this.rejectPendingQuit = undefined
      }
      await this.teardown()
      this.emit('end')
    })()
    // A connect() issued meanwhile re-opens only once this close — its 'end'
    // included — is over.
    this.quitDone = closing.then(noop, noop)
    await closing
    return 'OK'
  }

  /**
   * Hard close. Unlike {@link quit} this does *not* drain. Real node-redis'
   * `disconnect()` is literally `Promise.resolve(this.destroy())`, so all of
   * it — including the throw on an already-closed client — happens
   * synchronously inside destroy(), before any promise exists:
   * `client.disconnect().catch(...)` crashes against the real client, and so
   * it does here.
   */
  // Deliberately NOT `async`: that would turn destroy()'s synchronous throw into
  // a rejection, which is exactly the divergence this mirrors away.
  disconnect(): Promise<void> {
    this.destroy()
    return Promise.resolve()
  }

  /**
   * node-redis exposes a synchronous destroy(). It flushes — every unit of
   * work not yet answered, queued or executing, rejects with
   * {@link disconnectsClientError} — then tears down and emits 'end' in-line.
   *
   * Escalating a pending {@link quit} (the "graceful, then force" teardown
   * pattern) follows real node-redis v6 exactly as observed against a live
   * server: the flush also rejects the quit() itself, and then destroy() STILL
   * throws `ClientClosedError`, and no 'end' is emitted. That is because real
   * destroy() flushes its queue first and only then reaches its socket, which
   * the pending quit() had already marked closed. (Real node-redis also leaks
   * the socket on this path — the server keeps the connection and the process
   * never exits. That is deliberately NOT reproduced: the facade still tears
   * everything down, so nothing hangs.)
   */
  destroy(): void {
    const rejectQuit = this.rejectPendingQuit
    if (this.closed && !rejectQuit) {
      throw clientClosedError()
    }
    // Flush first. Both flags go up synchronously, so nothing queued slips
    // past, and anything executing is rejected when it settles.
    this.closed = true
    this.closeCount += 1
    this.flushPendingWith = disconnectsClientError
    this.rejectPendingQuit = undefined
    rejectQuit?.(disconnectsClientError())
    // teardown() is async (it awaits the push-drain loop). Re-emit a rejection
    // as an 'error' event, which is what node-redis does with a teardown
    // failure — and, like any EventEmitter, that itself throws when nothing is
    // listening. teardown() releases everything it owns before this point, so
    // the throw leaks nothing. Its synchronous prefix closes the session, which
    // is what unblocks an executing BLPOP so the flush can reject it.
    void this.teardown().catch(err => this.emit('error', err))
    if (rejectQuit) {
      throw clientClosedError()
    }
    this.emit('end')
  }

  /**
   * Releases the session, pub/sub and (when owned) the state. Guarded by its
   * own flag rather than {@link closed}, which the close methods claim earlier
   * — `quit()` sets it before draining, so it is already true by the time
   * teardown runs. It never sets {@link closed} itself: a `connect()` issued
   * while a `quit()` drained has already flipped it back to open, and its
   * re-open waits for this release ({@link teardownDone}) before it runs.
   */
  private teardown(): Promise<void> {
    if (this.tornDown) {
      return this.teardownDone
    }
    this.tornDown = true
    const released = this.releaseResources()
    this.teardownDone = released.then(noop, noop)
    return released
  }

  /**
   * Close the command session and, with it, the pub/sub one. Returns the end of
   * the push-drain loop, if there is one to wait for, so no async iteration
   * dangles past teardown. The listener maps stay: they are the client's, and
   * the next connection re-subscribes them (#600).
   */
  private closeSessions(): Promise<void> | undefined {
    this.session.close()
    const { pubsub } = this
    if (!pubsub) {
      return undefined
    }
    this.pubsub = undefined
    pubsub.abort.abort()
    pubsub.session.close()
    return pubsub.drained
  }

  private async releaseResources(): Promise<void> {
    try {
      const drained = this.closeSessions()
      if (drained) {
        await drained
      }
    } finally {
      // In a `finally` because a push-drain loop that rejects must not strand
      // the state: closing it is what clears the self-rescheduling
      // active-expiry timer, and a live timer keeps the process alive.
      // Only the creating client owns the state graph — duplicates share it and
      // must not close it out from under their siblings.
      if (this.ownsState) {
        this.backend.state.close()
      }
    }
  }

  /**
   * Keep the pub/sub session on the client's protocol. A RESP3 node-redis
   * client subscribes on its one connection (only RESP2 needs a connection
   * reserved for pub/sub), so its subscriptions run at whatever that
   * connection negotiated: its `RESP` option, or a later `HELLO`. The facade
   * keeps a separate session for them, so it carries the command session's
   * version over before each (un)subscribe, and after any command that moves
   * it while subscribed (see {@link followingProtocol}). `CLIENT LIST` then
   * reports the subscriber at the client's `resp=`, as it does against a real
   * server.
   */
  private syncPubSubProtocol(
    pubsub: NonNullable<NodeRedisMockClient['pubsub']>,
  ): void {
    pubsub.session.setProtocolVersion(this.session.protocolVersion)
  }

  private ensurePubSub(): NonNullable<NodeRedisMockClient['pubsub']> {
    if (this.pubsub) {
      return this.pubsub
    }

    const abort = new AbortController()
    const { connection } = this
    const session = new ClientSession({
      server: this.backend.state,
      executor: this.backend.executor,
      database: this.session.selectedDatabase,
      // One connection to node-redis, so it goes with the command session.
      closeConnection: () => this.connectionLost(connection),
    })
    session.setProtocolVersion(this.session.protocolVersion)
    // Drain pushes for the lifetime of the subscription; route each delivered
    // message/pmessage frame to the registered listeners. The promise is held
    // so teardown can await its completion.
    const pubsub: NonNullable<NodeRedisMockClient['pubsub']> = {
      session,
      abort,
      drained: Promise.resolve(),
    }
    pubsub.drained = this.drainPushes(pubsub, abort.signal)
    this.pubsub = pubsub
    return pubsub
  }

  private async drainPushes(
    pubsub: NonNullable<NodeRedisMockClient['pubsub']>,
    signal: AbortSignal,
  ): Promise<void> {
    try {
      for await (const frame of pubsub.session.readPushes(signal)) {
        this.dispatchPush(pubsub, frame)
      }
    } catch (err) {
      if (!signal.aborted) {
        this.emit('error', err)
      }
    }
  }

  private dispatchPush(
    pubsub: NonNullable<NodeRedisMockClient['pubsub']>,
    frame: RedisResult,
  ): void {
    const value = frame.value
    if (value.kind !== 'push') {
      return
    }
    // A push frame's type is its `name` ('message' / 'pmessage' / 'subscribe' /
    // …); `items` is just the payload. We only deliver actual messages —
    // subscribe/unsubscribe confirmations are consumed elsewhere.
    const items = value.items.map(item =>
      decodeRedisValue(item, {
        ...NODE_REDIS_DECODE_OPTIONS,
        returnBuffers: true,
        version: pubsub.session.protocolVersion,
        profile: pubsub.session.server.profile,
      }),
    )

    if (value.name === 'message') {
      const [channel, message] = items
      notify(this.channelListeners.get(String(channel)), message, channel)
      return
    }

    if (value.name === 'pmessage') {
      const [pattern, channel, message] = items
      notify(this.patternListeners.get(String(pattern)), message, channel)
      return
    }

    if (value.name === 'smessage') {
      const [channel, message] = items
      notify(this.shardListeners.get(String(channel)), message, channel)
      return
    }

    // Only the server's own: the channel's slot left this node. Its listeners
    // go to whoever follows the slot, as in node-redis.
    if (value.name === 'sunsubscribe') {
      const channel = String(items[0])
      const listeners = this.shardListeners.get(channel)
      if (listeners) {
        this.shardListeners.delete(channel)
        this.emit('sharded-channel-moved', channel, listeners)
      }
    }
  }
}

/** How a {@link MultiCommands} runs its queue on the client it came from. */
type MultiRunner = {
  /** Replay the queue as MULTI … EXEC. */
  transaction: (
    queued: readonly NodeRedisCommandArgument[][],
    route: MultiRoute,
  ) => Promise<TransactionSpan>
  /** Run the queue without MULTI; rejects with the first command's error. */
  pipeline: (
    queued: readonly NodeRedisCommandArgument[][],
    route: MultiRoute,
  ) => Promise<NodeRedisReply[]>
}

/** Which node of a cluster a `multi()` runs on: `RedisClusterMultiCommand`'s state. */
type MultiRoute = {
  /** `multi(routing)`, else the first key a queued command came with. */
  firstKey?: NodeRedisCommandArgument
  /** Whether every queued command is read-only, so a replica may serve them. */
  isReadonly: boolean
}

/** A queued command's `transformReply` and the parser's `preserve`. */
type QueuedTransform = {
  transform: NodeRedisTransformReply
  preserve: unknown
}

type RedisErrorValue = Extract<RedisValue, { kind: 'error' }>

/** One replayed MULTI → … → EXEC span, with what each reply must decode under. */
type TransactionSpan = {
  /** EXEC's reply. */
  value: RedisValue
  /** The first command that failed to queue (EXEC then answered `EXECABORT`). */
  queueError?: RedisErrorValue
  /** The encoder's `TypeError` for the first command never written, if any. */
  encodeError?: unknown
  /** The protocol in force once the transaction finished. */
  respVersion: RespVersion
  /** The served profile, which spells a RESP2 `double`. */
  profile: CompatibilityProfile
  /** Protocol each queued command's reply was produced under, by index. */
  replyVersions: readonly RespVersion[]
}

/**
 * The RESP version each queued reply was produced under. A `HELLO` inside a
 * MULTI switches the protocol partway through EXEC, and real Redis encodes the
 * items before it under the old version and the rest — including `HELLO`'s own
 * reply — under the new one. Verified against Redis 8.0.6 with node-redis@6, in
 * both directions:
 *
 *   MULTI; ZRANGE z 0 -1 WITHSCORES; HELLO 3; ZRANGE …; EXEC   (on RESP2)
 *     → ["a","1","b","2"], <RESP3 map>, [["a",1],["b",2]]
 *   the same with HELLO 2 on a RESP3 connection
 *     → [["a",1],["b",2]], <RESP2 array>, ["a","1","b","2"]
 *
 * `ClientSession` gets this right for the wire path by pre-encoding each item
 * as it goes (its `sawProtocolSwitch`), but hands the facade only the decoded
 * array, so the switch is replayed here from the queue the facade owns.
 *
 * Only `HELLO <n>` is modelled — `RESET` is not queued by real Redis, it runs
 * immediately and aborts the transaction (verified: `MULTI; RESET; EXEC` →
 * `ERR EXEC without MULTI`). A queued `HELLO` that *fails* leaves the protocol
 * where it was, so the replay skips any whose slot in EXEC's array came back
 * an error; that is what makes it exact rather than a guess, and it is why
 * there is no "prediction missed, use the final version everywhere" fallback:
 * such a fallback is wrong for every item before the divergence (it decodes a
 * reply that ran at RESP2 as RESP3), and with failed HELLOs accounted for
 * there is nothing left for it to catch but a protocol-moving command this
 * facade does not know about — where a replay that is right up to the
 * divergence still beats a uniform value that is wrong before it.
 */
function replayProtocolSwitches(
  queued: readonly NodeRedisCommandArgument[][],
  before: RespVersion,
  result: RedisValue,
): RespVersion[] {
  const items =
    result.kind === 'array' || result.kind === 'set' ? result.items : []
  const versions: RespVersion[] = []
  let current = before
  queued.forEach((args, index) => {
    if (items[index]?.kind !== 'error') {
      current = protocolSwitchedBy(args) ?? current
    }
    versions.push(current)
  })
  return versions
}

/** The version a queued `HELLO <2|3>` switches to, or undefined for anything else. */
function protocolSwitchedBy(
  args: readonly NodeRedisCommandArgument[],
): RespVersion | undefined {
  if (args.length < 2 || toText(args[0]).toLowerCase() !== 'hello') {
    return undefined
  }
  const version = Number(toText(args[1]))
  return version === 2 || version === 3 ? version : undefined
}

function toText(arg: NodeRedisCommandArgument): string {
  return Buffer.isBuffer(arg) ? arg.toString('utf8') : arg
}

/**
 * node-redis' `zRangeArgument`: the bounds, then `BY` (only `'SCORE'` /
 * `'LEX'` add anything), `REV` and `LIMIT offset count`, in that order.
 */
function zRangeArguments(
  min: NodeRedisCommandArgument | number,
  max: NodeRedisCommandArgument | number,
  options: NodeRedisZRangeOptions | undefined,
): NodeRedisCommandArgument[] {
  const args = [doubleArgument(min), doubleArgument(max)]
  switch (options?.BY) {
    case 'SCORE':
      args.push('BYSCORE')
      break
    case 'LEX':
      args.push('BYLEX')
      break
  }
  if (options?.REV) {
    args.push('REV')
  }
  if (options?.LIMIT) {
    args.push(
      'LIMIT',
      options.LIMIT.offset.toString(),
      options.LIMIT.count.toString(),
    )
  }
  return args
}

/**
 * node-redis' `transformStringDoubleArgument`: a number is spelled the way
 * Redis parses a score bound (`Infinity` → `+inf`), anything else passes
 * through untouched.
 */
function doubleArgument(
  value: NodeRedisCommandArgument | number,
): NodeRedisCommandArgument {
  if (typeof value !== 'number') {
    return value
  }
  if (value === Infinity) {
    return '+inf'
  }
  if (value === -Infinity) {
    return '-inf'
  }
  return value.toString()
}

/**
 * MULTI builder mirroring node-redis' chainable transaction API. Queues curated
 * commands and replays them with a real MULTI/EXEC on the owning session, so the
 * server's transaction + WATCH semantics drive the result (EXEC returns an array
 * of replies, or `null` when a watched key changed). The two clients' own only
 * differ in `addCommand()`: {@link NodeRedisMockMulti} and
 * {@link NodeRedisMockClusterMulti}.
 */
abstract class MultiCommands {
  private readonly queued: NodeRedisCommandArgument[][] = []
  /** Per queued command: its `transformReply` and the parser's `preserve`. */
  private readonly transforms: (QueuedTransform | undefined)[] = []
  /** Only a cluster looks at it. */
  protected readonly route: MultiRoute = { isReadonly: true }
  private discarded = false

  /**
   * @param runner runs the queue on the client.
   * @param resp the client's configured `RESP`, which picks each node-redis
   *   command's `transformReply`.
   * @param typeMapping the `withTypeMapping()` of the client it came from.
   */
  constructor(
    private readonly runner: MultiRunner,
    private readonly resp: NodeRedisRespVersion = nodeRedisDefaultResp(),
    private readonly typeMapping?: NodeRedisTypeMapping,
  ) {
    MultiCommands.installNodeRedisCommands()
  }

  private static nodeRedisCommandsInstalled = false

  /**
   * node-redis' command methods on `multi()`, as `RedisClientMultiCommand`
   * builds them: parse with node-redis' parser, queue `parser.redisArgs`, and
   * keep the command's `transformReply` for {@link exec}. See
   * `CommandRunner.installNodeRedisCommands`.
   */
  private static installNodeRedisCommands(): void {
    if (MultiCommands.nodeRedisCommandsInstalled) {
      return
    }
    MultiCommands.nodeRedisCommandsInstalled = true
    const set = nodeRedisCommandSet(requireRedis())
    if (!set) {
      return
    }
    for (const [name, command] of Object.entries(set.commands)) {
      const curated = curatedMethod(MultiCommands.prototype, name)
      Object.defineProperty(MultiCommands.prototype, name, {
        configurable: true,
        writable: true,
        value: function (this: MultiCommands, ...args: unknown[]) {
          const form = curated ? nodeRedisForm(name, args) : args
          if (!form) {
            return curated?.apply(this, args)
          }
          const parser = parseNodeRedisCommand(set, command, form)
          const transform = transformReplyFor(command, this.resp)
          const policies = set.clusterPolicies
          return this.queue(
            parser.redisArgs,
            parser.firstKey,
            policies
              ? policies.isReplicaSafe(
                  policies.resolve(parser),
                  command.IS_READ_ONLY,
                )
              : command.IS_READ_ONLY,
            transform && { transform, preserve: parser.preserve },
          )
        },
      })
    }
  }

  /**
   * node-redis' `multi().select(db)`: queues SELECT, and the client keeps
   * `db` as its selected database once that succeeded.
   */
  select(db: number): this {
    return this.queue(['SELECT', String(db)], undefined, false)
  }

  set(
    key: NodeRedisCommandArgument,
    value: NodeRedisCommandArgument | number,
    options?: NodeRedisSetOptions,
  ): this {
    return this.queue(setArguments(key, value, [options]), key, false)
  }

  get(key: string): this {
    return this.queue(['GET', key], key, true)
  }

  del(...keys: NodeRedisVariadicArgument[]): this {
    const names = variadicArguments(keys)
    return this.queue(['DEL', ...names], names[0], false)
  }

  incr(key: string): this {
    return this.queue(['INCR', key], key, false)
  }

  hSet(
    key: NodeRedisCommandArgument,
    field: NodeRedisHashValue,
    value: NodeRedisHashValue,
  ): this
  hSet(key: NodeRedisCommandArgument, fields: NodeRedisHashFields): this
  hSet(
    key: NodeRedisCommandArgument,
    fields: NodeRedisHashValue | NodeRedisHashFields,
    value?: NodeRedisHashValue,
  ): this {
    return this.queue(
      ['HSET', key, ...hashFieldArguments(fields, value)],
      key,
      false,
    )
  }

  hGet(key: string, field: string): this {
    return this.queue(['HGET', key, field], key, true)
  }

  protected queue(
    args: NodeRedisCommandArgument[],
    firstKey: NodeRedisCommandArgument | undefined,
    isReadonly: boolean | undefined,
    transform?: QueuedTransform,
  ): this {
    this.queued.push(args)
    this.transforms.push(transform)
    this.route.firstKey ??= firstKey
    this.route.isReadonly &&= isReadonly === true
    return this
  }

  /**
   * Replay the queued commands inside a real MULTI/EXEC and return the array of
   * decoded replies. Matching node-redis, a watch-aborted transaction throws a
   * `WatchError` (never returns null), and per-command errors are aggregated
   * into a single `MultiErrorReply` carrying every reply + the error indexes
   * (on a `redis` that has that class — older ones resolve, errors inline).
   *
   * The queue is kept, so calling it again runs the commands again (#640).
   *
   * @param execAsPipeline run {@link execAsPipeline} instead.
   */
  async exec(execAsPipeline = false): Promise<NodeRedisReply[]> {
    if (execAsPipeline) {
      return this.execAsPipeline()
    }
    this.assertNotDiscarded()
    // Commands queued while this run waits its turn belong to the next one.
    const transforms = [...this.transforms]

    const {
      value: result,
      queueError,
      encodeError,
      respVersion,
      profile,
      replyVersions,
    } = await this.runner.transaction([...this.queued], { ...this.route })
    const errors = redisErrors()

    if (encodeError !== undefined) {
      // node-redis rejects the un-encodable command while writing, before any
      // reply is read, so its TypeError rejects exec() ahead of every reply
      // error; the other commands and EXEC still ran (#490).
      throw encodeError
    }
    if (queueError) {
      // node-redis pipelines MULTI, the queued commands and EXEC and awaits
      // them together, so the first command that failed to queue rejects the
      // whole exec() with its own error, ahead of EXEC's `EXECABORT` (#510).
      throw new errors.SimpleError(redisErrorText(queueError))
    }
    if (result.kind === 'null' || result.kind === 'null-array') {
      // RESP2 `*-1` (a watched key changed). node-redis throws, never null.
      throw new errors.WatchError()
    }
    if (result.kind !== 'array' && result.kind !== 'set') {
      // Any other EXEC reply — an error — rejects as decoded.
      return [decodeReply(result, respVersion, profile)]
    }

    const replies: unknown[] = []
    const errorIndexes: number[] = []
    result.items.forEach((item, index) => {
      if (item.kind === 'error') {
        replies.push(new errors.SimpleError(redisErrorText(item)))
        errorIndexes.push(index)
        return
      }
      const reply = decodeReply(
        item,
        replyVersions[index] ?? respVersion,
        profile,
        this.typeMapping,
      )
      // node-redis' `transformReplies`: each successful reply through its
      // command's `transformReply`; errors stay as they are.
      replies.push(
        transformQueuedReply(reply, transforms[index], this.typeMapping),
      )
    })

    // A `redis` older than 4.6.12 has no MultiErrorReply, and its `exec()`
    // resolves with each failed command's error inline instead of throwing.
    if (errorIndexes.length > 0 && errors.MultiErrorReply) {
      throw new errors.MultiErrorReply(replies, errorIndexes)
    }
    return replies as NodeRedisReply[]
  }

  /** node-redis' alias of {@link exec}. */
  EXEC(execAsPipeline = false): Promise<NodeRedisReply[]> {
    return this.exec(execAsPipeline)
  }

  /** node-redis' {@link exec} with typed replies: the same call at runtime. */
  execTyped(execAsPipeline = false): Promise<NodeRedisReply[]> {
    return this.exec(execAsPipeline)
  }

  /**
   * Send the queued commands as a plain pipeline, without MULTI/EXEC, and
   * return their decoded replies. Every command runs, but the first error
   * rejects the call with that `SimpleError`, never a `MultiErrorReply`.
   * Like {@link exec}, it can be called again.
   */
  async execAsPipeline(): Promise<NodeRedisReply[]> {
    this.assertNotDiscarded()
    if (this.queued.length === 0) {
      // Decided before the client is looked at: a closed one resolves too.
      return []
    }
    const transforms = [...this.transforms]
    const replies = await this.runner.pipeline([...this.queued], {
      ...this.route,
    })
    return replies.map(
      (reply, index) =>
        transformQueuedReply(
          reply,
          transforms[index],
          this.typeMapping,
        ) as NodeRedisReply,
    )
  }

  /** node-redis' {@link execAsPipeline} with typed replies: the same call at runtime. */
  execAsPipelineTyped(): Promise<NodeRedisReply[]> {
    return this.execAsPipeline()
  }

  /**
   * Drop the queued commands without running them; the multi cannot be used
   * after it. A facade extra: node-redis' `multi()` has no `discard()`.
   */
  async discard(): Promise<void> {
    this.assertNotDiscarded()
    this.discarded = true
    // No MULTI was opened on the session yet (we only open it in exec()), so
    // discarding is purely client-side: drop the queue.
    this.queued.length = 0
    this.transforms.length = 0
  }

  private assertNotDiscarded(): void {
    if (this.discarded) {
      throw new Error('this multi has already been discarded')
    }
  }
}

/** The standalone client's `multi()`. */
// eslint-disable-next-line @typescript-eslint/no-unsafe-declaration-merging -- see NodeRedisCommandMethods
export class NodeRedisMockMulti extends MultiCommands {
  /** Generic escape hatch: queue any raw command. */
  addCommand(args: NodeRedisCommandArgument[]): this {
    return this.queue(args, undefined, undefined)
  }
}

/** The cluster client's `multi(routing?)`, see {@link NodeRedisMockCluster.multi}. */
// eslint-disable-next-line @typescript-eslint/no-unsafe-declaration-merging -- see NodeRedisCommandMethods
export class NodeRedisMockClusterMulti extends MultiCommands {
  constructor(
    runner: MultiRunner,
    routing: NodeRedisCommandArgument | undefined,
    resp?: NodeRedisRespVersion,
    typeMapping?: NodeRedisTypeMapping,
  ) {
    super(runner, resp, typeMapping)
    this.route.firstKey = routing
  }

  /**
   * node-redis' escape hatch on a cluster: queue any raw command. Its keys are
   * not looked at: `firstKey` picks the node unless `multi(routing)` or an
   * earlier command did, and without `isReadonly` the whole batch goes to a
   * master. `transformReply` is applied to the command's reply.
   */
  addCommand(
    firstKey: NodeRedisCommandArgument | undefined,
    isReadonly: boolean | undefined,
    args: NodeRedisCommandArgument[],
    transformReply?: NodeRedisTransformReply,
  ): this {
    if (!Array.isArray(args)) {
      throw new TypeError(
        'NodeRedisMockClusterMulti.addCommand(firstKey, isReadonly, args): args must be the command array, as in node-redis',
      )
    }
    return this.queue(
      args,
      firstKey,
      isReadonly,
      transformReply && { transform: transformReply, preserve: undefined },
    )
  }
}

function transformQueuedReply(
  reply: NodeRedisReply,
  queued: QueuedTransform | undefined,
  typeMapping: NodeRedisTypeMapping | undefined,
): unknown {
  return queued ? queued.transform(reply, queued.preserve, typeMapping) : reply
}

/**
 * In-memory node-redis cluster facade over a cluster {@link Backend}. Like a
 * real `RedisCluster`, it keeps one client per node ({@link nodeClient}), to
 * which it routes each command by slot. The curated method surface is inherited
 * unchanged from {@link CommandRunner}.
 */
// eslint-disable-next-line @typescript-eslint/no-unsafe-declaration-merging -- see NodeRedisCommandMethods
export class NodeRedisMockCluster extends CommandRunner {
  private readonly topology: RedisClusterTopology
  /**
   * Whether this client built the backend. Only the creator closes it; a
   * {@link duplicate} shares it and closes just its own sessions, as the
   * standalone client's `ownsState` does.
   */
  private readonly ownsBackend: boolean
  private readonly useReplicas: boolean
  /** node-redis' node objects, one per node id, kept so they compare by identity. */
  private readonly nodeObjects = new Map<string, NodeRedisMockClusterNode>()
  /** The connected client per node id, opened by the first use of the node. */
  private readonly nodeClients = new Map<
    string,
    { client: NodeRedisMockClient; readonly: boolean }
  >()
  /** node-redis' `pubSubNode`: the client of channel and pattern subscriptions. */
  private pubSubClient?: NodeRedisMockClient
  /** node-redis' `master.pubSub`: per node id, the client of its shard channels. */
  private readonly shardPubSubClients = new Map<string, NodeRedisMockClient>()
  /** Per master id, whose turn the next read is, see {@link getSlotRandomNode}. */
  private readonly readTurns = new Map<string, number>()
  /** Nodes of keyless commands and the cursors of cluster-wide `SCAN`s. */
  private readonly routing = new ClusterRouting<
    NodeRedisMockClusterNode,
    NodeRedisMockClient
  >(this, () => this.backend.nodes[0].state.clock.now())
  private readonly socketOptions: NodeRedisMockClientOptions['socket']
  /**
   * RESP version for the client as a whole, not for one node. Real node-redis
   * hands its `RESP` setting to every node client when it builds the slot map
   * (`@redis/client`'s `cluster-slots`), so no key can come back in the other
   * protocol's shape. `HELLO` is keyless, so it only ever reaches one node
   * ({@link protocolClient}); the version it negotiates is held here and
   * replayed onto each other node's client by {@link syncProtocol} before that
   * one serves a command. Reading *this* rather than the serving session's version is also
   * what keeps two concurrent commands on different nodes from decoding under
   * each other's protocol.
   *
   * What it does not remove — and cannot — is the ambiguity of a `HELLO` that
   * is itself in flight. Commands here run concurrently, so every command
   * already running when the switch lands reads this field only when its reply
   * is decoded: the replies that can come back in the other protocol's shape
   * are bounded by the set of commands in flight at that moment, not by one.
   * Real node-redis has the same ambiguity for the same reason — its parser
   * belongs to the connection, not to the individual reply — so the point of
   * the conditional write in {@link run} is to stop that window outliving the
   * switch, not to close it.
   */
  private clientRespVersion: RespVersion
  /** The node's client whose command last moved {@link clientRespVersion}. */
  private protocolClient?: NodeRedisMockClient
  /** The `RESP` this client was configured with: its handshake protocol. */
  private readonly resp: NodeRedisRespVersion

  private constructor(
    private readonly backend: Backend,
    options: NodeRedisMockClusterOverrides,
    ownsBackend = true,
  ) {
    super(options.commandOptions)
    this.topology = backend.topology
    this.useReplicas = options.useReplicas ?? false
    this.ownsBackend = ownsBackend
    this.resp = options.RESP ?? nodeRedisDefaultResp()
    this.clientRespVersion = this.resp
    this.socketOptions = options.socket
    queueMicrotask(() => {
      this.emit('connect')
      this.emit('ready')
    })
  }

  static create(
    options: NodeRedisMockClusterOptions,
    clientOptions: NodeRedisMockClientOptions = {},
    compatibility?: CompatibilitySpec,
    enableDebugCommand?: EnableDebugCommand,
    randomSeed?: number,
    clock?: MockClock,
  ): NodeRedisMockCluster {
    const backend = createBackend({
      cluster: {
        masters: options.masters,
        replicas: options.replicas,
        basePort: SOCKETLESS_CLUSTER_BASE_PORT,
      },
      enableDebugCommand,
      compatibility,
      randomSeed,
      clock: clock?.serverClock,
    })
    return new NodeRedisMockCluster(backend, {
      ...clientOptions,
      useReplicas: options.useReplicas,
    })
  }

  async connect(): Promise<this> {
    return this
  }

  override withCommandOptions(options: NodeRedisCommandOptions): this {
    return this.view(options)
  }

  /**
   * A second cluster client over the **same** nodes and keyspace, returned
   * synchronously like node-redis' `duplicate(overrides)`, with this client's
   * `RESP` unless `overrides` says otherwise. It has its own connection
   * per node, so a blocked command on one client does not hold up
   * the other, and closing it leaves the nodes to the client that built them.
   * Like the standalone {@link NodeRedisMockClient.duplicate} it is already
   * open; `connect()` resolves at once.
   */
  duplicate(
    overrides: NodeRedisMockClusterOverrides = {},
  ): NodeRedisMockCluster {
    return new NodeRedisMockCluster(
      this.backend,
      {
        RESP: 'RESP' in overrides ? overrides.RESP : this.resp,
        socket: 'socket' in overrides ? overrides.socket : this.socketOptions,
        commandOptions:
          'commandOptions' in overrides
            ? overrides.commandOptions
            : this.commandOptions,
        useReplicas:
          'useReplicas' in overrides ? overrides.useReplicas : this.useReplicas,
      },
      false,
    )
  }

  /**
   * node-redis' `cluster.slots`: one entry per hash slot (16384), each the
   * `{ master }` shard that owns it, with its `replicas` under `useReplicas`.
   * Read from the live topology on each access; the node objects are shared
   * with {@link masters} and {@link replicas}.
   */
  get slots(): NodeRedisMockClusterShard[] {
    const shards = new Map<string, NodeRedisMockClusterShard>()
    const slots: NodeRedisMockClusterShard[] = []
    for (let slot = 0; slot < REDIS_CLUSTER_SLOT_COUNT; slot++) {
      const owner = this.topology.getSlotOwner(slot)
      if (!owner) {
        continue
      }
      let shard = shards.get(owner.id)
      if (!shard) {
        shard = this.shardOf(owner)
        shards.set(owner.id, shard)
      }
      slots[slot] = shard
    }
    return slots
  }

  /** node-redis' `cluster.masters`: `{ id, host, port, address, readonly }` per master. */
  get masters(): NodeRedisMockClusterNode[] {
    return this.topology.nodes
      .filter(node => node.role === 'master')
      .map(node => this.nodeObject(node))
  }

  /** node-redis' `cluster.replicas`: empty without `useReplicas`. */
  get replicas(): NodeRedisMockClusterNode[] {
    return this.useReplicas
      ? this.topology.nodes
          .filter(node => node.role === 'replica')
          .map(node => this.nodeObject(node))
      : []
  }

  /**
   * node-redis' `cluster.nodeByAddress`: `host:port` to the node object, of
   * {@link masters} and {@link replicas}.
   */
  get nodeByAddress(): Map<string, NodeRedisMockClusterNode> {
    return new Map(
      [...this.masters, ...this.replicas].map(node => [node.address, node]),
    )
  }

  /**
   * node-redis' `cluster.pubSubNode`: the node serving {@link subscribe} and
   * {@link pSubscribe} and its client, while there is a subscription.
   */
  get pubSubNode():
    { address: string; client: NodeRedisMockClient } | undefined {
    const client = this.pubSubClient
    return client && { address: this.masters[0].address, client }
  }

  /**
   * node-redis' `cluster.nodeClient(node)`: the client this cluster uses for
   * the node, connected. Commands on it run on that node whatever their keys
   * (another node's reject with `MOVED`), and share its one connection with
   * the cluster client's own commands. `duplicate()` it for another one.
   */
  async nodeClient(
    node: Pick<NodeRedisMockClusterNode, 'id'>,
  ): Promise<NodeRedisMockClient> {
    return this.clientFor(node.id)
  }

  /**
   * node-redis' `cluster.getSlotRandomNode(slot)`: with `useReplicas` the
   * nodes of the slot's shard in turn, from a random one on, else its master.
   * For a slot without an owner it is a node that answers `CLUSTERDOWN`.
   */
  getSlotRandomNode(slot: number): NodeRedisMockClusterNode {
    const { master, replicas = [] } = this.shardOf(this.slotOwner(slot))
    const nodes = [master, ...replicas]
    const turn =
      this.readTurns.get(master.id) ??
      this.backend.nodes[0].state.random.index(nodes.length)
    this.readTurns.set(master.id, turn + 1)
    return nodes[turn % nodes.length]
  }

  private shardOf(master: RedisClusterNode): NodeRedisMockClusterShard {
    const shard: NodeRedisMockClusterShard = { master: this.nodeObject(master) }
    if (this.useReplicas) {
      shard.replicas = this.topology.nodes
        .filter(node => node.role === 'replica' && node.masterId === master.id)
        .map(node => this.nodeObject(node))
    }
    return shard
  }

  private nodeObject(node: RedisClusterNode): NodeRedisMockClusterNode {
    let object = this.nodeObjects.get(node.id)
    if (!object) {
      object = {
        id: node.id,
        host: node.host,
        port: node.port,
        address: `${node.host}:${node.port}`,
        readonly: false,
      }
      this.nodeObjects.set(node.id, object)
    }
    // CLUSTER FAILOVER and REPLICATE change it.
    object.readonly = node.role === 'replica'
    return object
  }

  /**
   * node-redis' cluster escape hatch, `sendCommand(firstKey, isReadonly,
   * args, options?)`. Like the command methods it follows the command's
   * policies ({@link dispatch}), so `firstKey` does not send a keyless command
   * to a node of choice: use {@link nodeClient}. A keyed command runs on the
   * owner of `firstKey`, and rejects with `MaxCommandRedirectionsError` when
   * another node owns its keys; without a `firstKey` it runs on the owner of
   * its own keys. A multi-key command split per slot (`MGET`, `DEL`, ...) goes
   * by its own keys either way. With `useReplicas`, `isReadonly` lets a replica
   * serve it; `options` go over the client's command options.
   */
  async sendCommand(
    firstKey: NodeRedisCommandArgument | undefined,
    isReadonly: boolean | undefined,
    args: NodeRedisCommandArgument[],
    options?: NodeRedisCommandOptions,
  ): Promise<NodeRedisReply> {
    if (!Array.isArray(args)) {
      throw new TypeError(
        'NodeRedisMockCluster.sendCommand(firstKey, isReadonly, args): args must be the command array, as in node-redis',
      )
    }
    const merged = { ...this.commandOptions, ...options }
    const set = nodeRedisCommandSet(requireRedis())
    if (!set?.clusterPolicies) {
      return this.decode(
        await this.run(args, { firstKey, isReadonly, commandOptions: merged }),
        merged,
      )
    }
    const parser = new set.Parser()
    parser.push(...args)
    if (firstKey !== undefined) {
      parser.markRoutingKey?.(firstKey)
    }
    return this.dispatch(parser, isReadonly, merged, (value, _parser, opts) =>
      this.decode(value, opts),
    ) as Promise<NodeRedisReply>
  }

  /**
   * node-redis 6.2+'s `_executeWithPolicies`: a multi-key command is split per
   * slot, a cluster-wide one goes to every master or node, any other keyless
   * one to a node in turn. Before 6.2 every command goes to one node.
   */
  protected override dispatch(
    parser: NodeRedisCommandParser,
    isReadonly: boolean | undefined,
    options: NodeRedisCommandOptions | undefined,
    read: ReplyReader,
  ): Promise<unknown> {
    const policies = nodeRedisCommandSet(requireRedis())?.clusterPolicies
    if (!policies) {
      return super.dispatch(parser, isReadonly, options, read)
    }
    return runWithPolicies(
      policies,
      this.routing,
      { parser, isReadonly, options },
      async (command, { options, ...target }) =>
        read(
          await this.run(command.redisArgs, {
            ...target,
            firstKey: command.firstKey,
            commandOptions: options,
          }),
          command,
          options,
        ),
    )
  }

  // --- scan iterators ------------------------------------------------------
  //
  // node-redis 6.4+'s. The keyed ones stay on the slot's master, whose cursors
  // they follow, with `useReplicas` too.

  /**
   * Iterate `SCAN` over every master, one array of keys per reply. Leaving the
   * loop early frees its cursor.
   */
  async *scanIterator(
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<string[], void, undefined> {
    let cursor: string | undefined
    try {
      const scan = async (from: string) => {
        try {
          const reply = await this.scan(from, options)
          cursor = String(reply.cursor)
          return reply
        } catch (err) {
          const entry = this.routing.lookupScanCursor(String(from))
          if (entry && !this.nodeByAddress.has(entry.address)) {
            throw new (redisErrors().ScanIteratorInterruptedError)(
              err,
              'Scan iteration was interrupted because the cluster node serving the cursor left the cluster',
            )
          }
          throw err
        }
      }
      yield* scanPages(options?.cursor, scan, reply => reply.keys as string[])
    } finally {
      if (cursor !== undefined) {
        this.routing.evictScanCursor(cursor)
      }
    }
  }

  /** Iterate `HSCAN`, one array of `{ field, value }` per reply. */
  hScanIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<{ field: string; value: string }[], void, undefined> {
    const client = this.overlay('masterOnly', true)
    return scanPages(
      options?.cursor,
      cursor => client.hScan(key, cursor, options),
      reply => reply.entries,
    )
  }

  /**
   * Iterate `HSCAN`, one array of values per reply. Before node-redis 6.2 the
   * real one yields the fields, as {@link hScanNoValuesIterator}.
   */
  hScanValuesIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<string[], void, undefined> {
    const client = this.overlay('masterOnly', true)
    return scanPages(
      options?.cursor,
      cursor => client.hScan(key, cursor, options),
      reply => reply.entries.map((entry: { value: string }) => entry.value),
    )
  }

  /** Iterate `HSCAN … NOVALUES`, one array of fields per reply. */
  hScanNoValuesIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<string[], void, undefined> {
    const client = this.overlay('masterOnly', true)
    return scanPages(
      options?.cursor,
      cursor => client.hScanNoValues(key, cursor, options),
      reply => reply.fields,
    )
  }

  /** Iterate `SSCAN`, one array of members per reply. */
  sScanIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<string[], void, undefined> {
    const client = this.overlay('masterOnly', true)
    return scanPages(
      options?.cursor,
      cursor => client.sScan(key, cursor, options),
      reply => reply.members,
    )
  }

  /** Iterate `ZSCAN`, one array of `{ value, score }` per reply. */
  zScanIterator(
    key: NodeRedisCommandArgument,
    options?: NodeRedisScanIteratorOptions,
  ): AsyncGenerator<NodeRedisZMember[], void, undefined> {
    const client = this.overlay('masterOnly', true)
    return scanPages(
      options?.cursor,
      cursor => client.zScan(key, cursor, options),
      reply => reply.members,
    )
  }

  protected get respVersion(): RespVersion {
    return this.clientRespVersion
  }

  protected get nodeRedisResp(): NodeRedisRespVersion {
    return this.resp
  }

  /**
   * node-redis' `cluster.multi(routing?)`: the transaction runs on one node,
   * the slot owner of `routing` or else of the first queued command with a
   * key (`RedisClusterMultiCommand`'s `firstKey`); a keyless one goes to a
   * node in turn. With `useReplicas`, one of read-only commands takes the next
   * node of the shard ({@link getSlotRandomNode}). Keys of other slots answer
   * `CROSSSLOT` (or `MOVED`) there, as on a real cluster. It runs on that
   * node's {@link nodeClient}, so a `watch()` made there guards it.
   */
  multi(routing?: NodeRedisCommandArgument): NodeRedisMockClusterMulti {
    // node-redis 6.4's `pickBatchOptions`, as far as the facade knows them.
    const { typeMapping, abortSignal } = this.commandOptions ?? {}
    const batchOptions = { typeMapping, abortSignal }
    const nodeFor = ({ firstKey, isReadonly }: MultiRoute) =>
      this.nodeClient(this.nodeForCommand([], firstKey, isReadonly))
    return new NodeRedisMockClusterMulti(
      {
        transaction: async (queued, route) => {
          let client = await nodeFor(route)
          let asking = false
          // node-redis' `_execute`, as in {@link run}: ASKING lasts for the
          // MULTI, and after a `-MOVED` the `firstKey` picks a node again,
          // which with `useReplicas` may be another one of its shard.
          for (let redirections = 0; ; redirections++) {
            const ask = asking
            // Issued together, so nothing comes between them.
            const [, span] = await Promise.all([
              client._runOnConnection(async session => {
                await this.syncProtocol(session)
                if (ask) {
                  await runOnSession(session, ['ASKING'])
                }
              }),
              client.withCommandOptions(batchOptions)._executeMulti(queued),
            ])
            // Refused when queued or, on Valkey 9.0, by EXEC.
            const redirect = span.queueError ?? span.value
            if (span.encodeError !== undefined || !isRedirect(redirect)) {
              return span
            }
            if (redirections >= MAX_COMMAND_REDIRECTIONS) {
              throwTooManyRedirections(redirect)
              return span
            }
            asking = redirect.code === 'ASK'
            client =
              asking || route.firstKey === undefined
                ? await this.redirectTarget(redirect)
                : await nodeFor(route)
          }
        },
        // node-redis sends the whole pipeline to that one node and follows no
        // redirect: a key served elsewhere rejects with its `MOVED`.
        pipeline: async (queued, route) => {
          const client = await nodeFor(route)
          return client
            .withCommandOptions(batchOptions)
            ._executePipeline(queued, (session, run) =>
              this.runSynced(client, session, run),
            )
        },
      },
      routing,
      this.resp,
      this.commandOptions?.typeMapping,
    )
  }

  protected get profile(): CompatibilityProfile {
    // Every node shares one hoisted profile (see createBackend).
    return this.backend.nodes[0].state.profile
  }

  // --- pub/sub -------------------------------------------------------------
  //
  // As in node-redis, subscriptions have clients of their own: one for
  // channels and patterns, on a node picked by the cluster client (a random
  // one there, the first master here), and one per master for the shard
  // channels of its slots. Each is opened by the first subscription and closed
  // with the last. They reconnect and re-subscribe like any client.

  async subscribe<T extends boolean = false>(
    channels: NodeRedisVariadicArgument,
    listener: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    await this.pubSub().subscribe(channels, listener, bufferMode)
  }

  async pSubscribe<T extends boolean = false>(
    patterns: NodeRedisVariadicArgument,
    listener: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    await this.pubSub().pSubscribe(patterns, listener, bufferMode)
  }

  async unsubscribe<T extends boolean = false>(
    channels?: NodeRedisVariadicArgument,
    listener?: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    await this.pubSubClient?.unsubscribe(channels, listener, bufferMode)
    this.releasePubSub()
  }

  async pUnsubscribe<T extends boolean = false>(
    patterns?: NodeRedisVariadicArgument,
    listener?: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    await this.pubSubClient?.pUnsubscribe(patterns, listener, bufferMode)
    this.releasePubSub()
  }

  /**
   * Subscribe to shard channels on the owner of the first one's slot; one of
   * another slot rejects the call with the server's `CROSSSLOT`.
   */
  async sSubscribe<T extends boolean = false>(
    channels: NodeRedisVariadicArgument,
    listener: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    const { id } = this.shardChannelOwner(channels)
    let client = this.shardPubSubClients.get(id)
    if (!client) {
      client = this.openNodeClient(id)
      client.on('__MOVED', (moved: Map<string, PubSubListeners>) =>
        this.resubscribeMoved(moved),
      )
      // Followed by node-redis 6.0.1+: before, its cluster client listens for
      // another event than its clients emit, and loses the listeners.
      client.on(
        'sharded-channel-moved',
        (channel: string, listeners: PubSubListeners) =>
          this.resubscribeMoved(new Map([[channel, listeners]]), err =>
            this.emit('sharded-channel-moved-error', err, channel, listeners),
          ),
      )
      this.shardPubSubClients.set(id, client)
    }
    await client.sSubscribe(channels, listener, bufferMode)
  }

  async sUnsubscribe<T extends boolean = false>(
    channels: NodeRedisVariadicArgument,
    listener?: NodeRedisPubSubListener<T>,
    bufferMode?: T,
  ): Promise<void> {
    const { id } = this.shardChannelOwner(channels)
    const client = this.shardPubSubClients.get(id)
    if (!client) {
      return
    }
    await client.sUnsubscribe(channels, listener, bufferMode)
    if (!client.isPubSubActive && this.shardPubSubClients.get(id) === client) {
      this.shardPubSubClients.delete(id)
      client.destroy()
    }
  }

  // node-redis' other spelling of each.
  readonly SUBSCRIBE = this.subscribe
  readonly UNSUBSCRIBE = this.unsubscribe
  readonly PSUBSCRIBE = this.pSubscribe
  readonly PUNSUBSCRIBE = this.pUnsubscribe
  readonly SSUBSCRIBE = this.sSubscribe
  readonly SUNSUBSCRIBE = this.sUnsubscribe

  private pubSub(): NodeRedisMockClient {
    this.pubSubClient ??= this.openNodeClient(this.masters[0].id)
    return this.pubSubClient
  }

  private releasePubSub(): void {
    const client = this.pubSubClient
    if (client && !client.isPubSubActive) {
      this.pubSubClient = undefined
      client.destroy()
    }
  }

  private shardChannelOwner(
    channels: NodeRedisVariadicArgument,
  ): RedisClusterNode {
    const first = isArgumentList(channels) ? channels[0] : channels
    return this.slotOwner(keyHashSlot(toBuffer(first)))
  }

  /** Shard channels a client found, or was told, to be on another node by now. */
  private resubscribeMoved(
    moved: Map<string, PubSubListeners>,
    report = (err: unknown): void => this.emitError('error', err),
  ): void {
    for (const [channel, { strings, buffers }] of moved) {
      for (const listener of buffers) {
        this.sSubscribe(channel, listener, true).catch(report)
      }
      for (const listener of strings) {
        this.sSubscribe(channel, listener).catch(report)
      }
    }
  }

  protected async run(
    args: NodeRedisCommandArgument[],
    {
      firstKey,
      isReadonly,
      commandOptions = this.commandOptions,
      client: target,
    }: RunOptions = {},
  ): Promise<RedisValue> {
    const signal = commandOptions?.abortSignal
    // On a closed cluster this throws ClientClosedError, as node-redis does from
    // 6.2 on; before, it crashes with a TypeError from its own reset slot map.
    let client =
      target ??
      (await this.nodeClient(this.nodeForCommand(args, firstKey, isReadonly)))
    let asking = false
    // node-redis' `_execute` follows `-ASK slot host:port` (a key of a slot
    // being resharded is already on the target): ASKING then the command on
    // the target node, up to `maxCommandRedirections` (16) times. It follows
    // `-MOVED` to the node it names only without a `firstKey`: with one it picks
    // a node for that key again, the one it came from unless `isReadonly` takes
    // the nodes of the shard in turn. So a write sent as read-only gets from a
    // replica to the master, and a key of another shard is never reached.
    for (let redirections = 0; ; redirections++) {
      const on: NodeRedisMockClient = client
      const ask: boolean = asking
      const value: RedisValue = await on._runOnConnection(async session => {
        if (ask) {
          await this.syncProtocol(session)
          await runOnSession(session, ['ASKING'])
        }
        return this.runSynced(on, session, () => runOnSession(session, args))
      }, signal)
      if (!isRedirect(value)) {
        return value
      }
      if (redirections >= MAX_COMMAND_REDIRECTIONS) {
        throwTooManyRedirections(value)
        return value
      }
      asking = value.code === 'ASK'
      client =
        asking || firstKey === undefined
          ? await this.redirectTarget(value)
          : await this.nodeClient(
              this.nodeForCommand(args, firstKey, isReadonly),
            )
    }
  }

  /** The client of the node an `-ASK` or `-MOVED` names. */
  private async redirectTarget({
    message,
  }: RedisErrorValue): Promise<NodeRedisMockClient> {
    const address = message.slice(message.lastIndexOf(' ') + 1)
    const client = await this.routing.getMasterByAddress(address)
    if (!client) {
      throw new Error(`Cannot find node ${address}`)
    }
    return client
  }

  /** Run one command on `session` at {@link clientRespVersion}, following it if it moves the protocol. */
  private async runSynced<T>(
    client: NodeRedisMockClient,
    session: ClientSession,
    work: () => Promise<T>,
  ): Promise<T> {
    await this.syncProtocol(session)
    // Captured *after* syncProtocol, which moves the session itself: reading
    // it earlier would make the first command on a newly-synced node look like
    // a protocol-moving one and re-adopt a version the client already holds.
    const before = session.protocolVersion
    const value = await work()
    // Adopt the version only when *this* command moved *this* session — a
    // HELLO or a RESET. Writing it unconditionally would let an ordinary
    // command racing a HELLO put its own stale version back: commands here run
    // concurrently, so a command that started before the HELLO landed sees a
    // session still on the old protocol and would undo the switch for the
    // whole client. Comparing before/after instead of matching on the command
    // name keeps RESET (and anything future) working without a second list of
    // protocol-moving commands to maintain.
    if (session.protocolVersion !== before) {
      this.clientRespVersion = session.protocolVersion
      this.protocolClient = client
    }
    return value
  }

  /**
   * Bring `session` up to {@link clientRespVersion}, which a `HELLO` may have
   * moved, before it serves a command. Done lazily, on the node's next command,
   * which is indistinguishable from doing it eagerly: a session that has not
   * run a command has not produced a reply to mis-shape.
   */
  private async syncProtocol(session: ClientSession): Promise<void> {
    if (session.protocolVersion === this.clientRespVersion) {
      return
    }
    await runOnSession(session, ['HELLO', String(this.clientRespVersion)])
  }

  // A real `RedisCluster` closes on completely different terms from a single
  // client, so do NOT copy the standalone contract here. Ground-truthed against
  // node-redis v6 driving a live 3-node cluster, and matching
  // `cluster/cluster-slots.js`, where every close routes through `#destroy()`:
  //
  //  - it emits 'disconnect', and NEVER 'end' — no 'end' emit exists anywhere
  //    under `cluster/`;
  //  - a redundant close does NOT throw. `#destroy()` resets its slot/node maps
  //    first, so a second call simply finds nothing to close, awaits
  //    `Promise.allSettled([])` and emits 'disconnect' AGAIN. The event is
  //    therefore once per close *call*, not once per open→closed transition;
  //  - quit()/disconnect()/destroy() all resolve `undefined` — the cluster's
  //    quit() returns `#destroy()`'s promise, not the standalone client's 'OK'.
  //
  // Each close closes every node's client (the pub/sub ones too) the same way,
  // so a quit() lets the commands already sent finish.

  quit(): Promise<void> {
    return this.closeClients(client => client.quit())
  }

  /** node-redis 5+'s `close()`: the same close as {@link quit}. */
  close(): Promise<void> {
    return this.closeClients(client => client.close())
  }

  disconnect(): Promise<void> {
    return this.closeClients(client => client.disconnect())
  }

  /** Synchronous in real node-redis too, so it emits in-line. */
  destroy(): void {
    this.closed = true
    for (const client of this.allClients()) {
      try {
        client.destroy()
      } catch {
        // That node's client was closed already.
      }
    }
    this.releaseBackend()
    this.emit('disconnect')
  }

  /**
   * node-redis' `#destroy()`: closes every client at once but emits
   * 'disconnect' only after `await Promise.allSettled(...)` — so the caller
   * never sees the event before the call returns, and always sees it before
   * the returned promise settles.
   */
  private async closeClients(
    close: (client: NodeRedisMockClient) => Promise<unknown>,
  ): Promise<void> {
    this.closed = true
    // `async`, since closing a closed client may throw.
    await Promise.allSettled(this.allClients().map(async c => close(c)))
    this.releaseBackend()
    this.emit('disconnect')
  }

  private allClients(): NodeRedisMockClient[] {
    return [
      ...Array.from(this.nodeClients.values(), ({ client }) => client),
      ...this.shardPubSubClients.values(),
      ...(this.pubSubClient ? [this.pubSubClient] : []),
    ]
  }

  /** Stop the backend, if this client built it; a duplicate leaves it be. */
  private releaseBackend(): void {
    if (this.ownsBackend) {
      this.backend.close()
    }
  }

  /**
   * The master that owns the slot of `firstKey`, as in node-redis, else of the
   * command's own first key: there a real client gets by following `-MOVED`. A
   * command with neither runs on a node in turn. With `useReplicas` a read-only
   * command takes the next node of the shard ({@link getSlotRandomNode}).
   *
   * There is deliberately no client-side rejection here: for a key set spanning
   * slots the node's `ClusterPolicy` raises the real error, `CROSSSLOT` or the
   * one about `SORT`'s BY/GET patterns.
   *
   * A raw `sendCommand(['SUBSCRIBE', …])` still puts that node's connection
   * into subscriber mode for good; {@link subscribe} has its own.
   */
  private nodeForCommand(
    args: NodeRedisCommandArgument[],
    firstKey?: NodeRedisCommandArgument,
    isReadonly?: boolean,
  ): Pick<NodeRedisMockClusterNode, 'id'> {
    const key = firstKey ?? this.routingKeys(args)[0]
    if (typeof key !== 'string' && !Buffer.isBuffer(key)) {
      // No key, or one the encoder is about to refuse.
      return this.routing.getRandomNode()
    }
    const slot = keyHashSlot(toBuffer(key))
    return isReadonly ? this.getSlotRandomNode(slot) : this.slotOwner(slot)
  }

  /** The slot's master; without one, a node that answers `CLUSTERDOWN`. */
  private slotOwner(slot: number): RedisClusterNode {
    return this.topology.getSlotOwner(slot) ?? this.topology.nodes[0]
  }

  /**
   * The command's routing keys, taken from the executor's own
   * {@link CommandExecutor.plan} — the exact extraction `ClusterPolicy` routes
   * on. Guessing them from the argument list gets multi-key commands (`MSET`,
   * `RENAME`), numkeys-prefixed ones (`EVAL`, `ZDIFF`, `LMPOP`), subcommand-
   * prefixed ones (`BITOP`) and STORE targets (`GEORADIUS … STORE`) wrong,
   * which picks the wrong node.
   *
   * Two invariants this leans on, neither enforced by a type:
   *
   *  - Planning is registry + schema only — no policy runs — so the node does
   *    not matter: `createBackend` gives all of them one executor. Per-node
   *    profiles would break it.
   *  - Every `RedisCommandError` out of `plan()` means "no keys we can route
   *    on" — an unregistered name, or an argument list the schema rejects.
   *    True while no registered command declares keys it cannot extract. Such
   *    a command without a `firstKey` goes to the next node in turn, and the
   *    normal pipeline turns it into the canonical error reply, exactly as the
   *    standalone client does, rather than growing a second error path here.
   *
   * Planning is not free — `session.execute` plans the command again, so a
   * cluster command pays two schema parses. A `routingKeysFor()` seam on the
   * executor would be cheaper and tidier, but with one call site it is not yet
   * worth the API.
   */
  private routingKeys(args: NodeRedisCommandArgument[]): readonly Buffer[] {
    if (args.length === 0) {
      return []
    }

    let encoded: Buffer[]
    try {
      encoded = encodeArguments(args)
    } catch {
      // Un-encodable: no route. The command itself rejects with the
      // encoder's TypeError when it is written (inside exec(), it alone).
      return []
    }
    const [name, ...rest] = encoded
    try {
      return this.backend.nodes[0].executor.plan(name, rest).keys
    } catch (err) {
      if (err instanceof RedisCommandError) {
        return []
      }
      throw err
    }
  }

  private clientFor(nodeId: string): NodeRedisMockClient {
    const isReplica = this.isReplica(nodeId)
    let opened = this.nodeClients.get(nodeId)
    if (opened && isReplica && !opened.readonly) {
      // node-redis' `#initiateSlotNode`: a master that became a replica gets a
      // READONLY client in place of the one it has.
      const { client } = opened
      opened = undefined
      this.forgetProtocolOf(client)
      client.close().catch(noop)
    }
    if (!opened) {
      opened = {
        client: this.openNodeClient(nodeId, isReplica),
        readonly: isReplica,
      }
      this.nodeClients.set(nodeId, opened)
    }
    return opened.client
  }

  private isReplica(nodeId: string): boolean {
    return this.topology.nodes.some(
      ({ id, role }) => id === nodeId && role === 'replica',
    )
  }

  /** The connection of a keyless HELLO is gone; the next one negotiates anew. */
  private forgetProtocolOf(client: NodeRedisMockClient): void {
    if (this.protocolClient === client) {
      this.clientRespVersion = this.resp
      this.protocolClient = undefined
    }
  }

  /**
   * node-redis' `#createClient(node)`: a client on that node, whose lost
   * connection this client reports as `'node-error'` and
   * `'node-reconnecting'` while it stays open itself. When the
   * `reconnectStrategy` gives up, only that node's client is closed.
   */
  private openNodeClient(
    nodeId: string,
    readonly = false,
  ): NodeRedisMockClient {
    if (this.closed) {
      throw clientClosedError()
    }
    const node = this.backend.nodes.find(({ id }) => id === nodeId)
    if (!node) {
      throw new Error(`No pipeline for cluster node ${nodeId}`)
    }
    const client = new NodeRedisMockClient({
      state: node.state,
      executor: node.executor,
      readonly,
      RESP: this.resp,
      socket: this.socketOptions,
    })
    const info = { host: node.host, port: node.port }
    client.on('error', (err: unknown) => {
      this.forgetProtocolOf(client)
      this.emitError('node-error', err, info)
    })
    client.on('reconnecting', () => this.emit('node-reconnecting', info))
    return client
  }
}

// --- shared helpers --------------------------------------------------------

/**
 * Replay MULTI → queued commands → EXEC on `session` as one span. EXEC is sent
 * even after a command failed to queue, so the session leaves MULTI (it
 * answers `EXECABORT`), exactly as node-redis pipelines it.
 *
 * A command the encoder refuses is never written: node-redis'
 * `commandsToWrite()` rejects just that command and writes the rest, EXEC
 * included (#490). Its `TypeError` is kept in {@link TransactionSpan.encodeError}.
 */
async function runTransactionSpan(
  session: ClientSession,
  queued: readonly NodeRedisCommandArgument[][],
): Promise<TransactionSpan> {
  await runOnSession(session, ['MULTI'])
  let queueError: RedisErrorValue | undefined
  let encodeError: unknown
  const written: NodeRedisCommandArgument[][] = []
  for (const args of queued) {
    let encoded: Buffer[]
    try {
      encoded = encodeArguments(args)
    } catch (err) {
      encodeError ??= err
      continue
    }
    written.push(args)
    const reply = await runEncoded(session, encoded)
    if (reply.kind === 'error') {
      queueError ??= reply
    }
  }
  const before = session.protocolVersion
  const value = await runOnSession(session, ['EXEC'])
  return {
    value,
    queueError,
    encodeError,
    respVersion: session.protocolVersion,
    profile: session.server.profile,
    replyVersions: replayProtocolSwitches(written, before, value),
  }
}

/**
 * Issue the queue of an `execAsPipeline()`, one `issue()` per command, and
 * resolve the decoded replies. `issue` must run its units in order with
 * nothing of this client in between.
 *
 * As in node-redis, which awaits the commands with one `Promise.all`, every
 * command runs and the first error rejects at once, even while a later
 * command is still blocked. The whole batch is encoded before any reply is
 * read, so the `TypeError` of a command the encoder refuses comes ahead of
 * every reply error; the other commands are still sent. Checked with
 * node-redis 6.0.0 against Redis 7.4.4 and 8.0.0.
 */
async function issuePipeline(
  queued: readonly NodeRedisCommandArgument[][],
  issue: <T>(
    run: (session: ClientSession) => Promise<T>,
  ) => Promise<T | undefined>,
  typeMapping: NodeRedisTypeMapping | undefined,
  onSuccess: (args: readonly NodeRedisCommandArgument[]) => void,
): Promise<NodeRedisReply[]> {
  // Stays empty when the write itself is rejected: then nothing is sent.
  const encoded: (Buffer[] | undefined)[] = []
  const written = issue(async () => {
    let encodeError: { cause: unknown } | undefined
    for (const args of queued) {
      try {
        encoded.push(encodeArguments(args))
      } catch (cause) {
        encoded.push(undefined)
        encodeError ??= { cause }
      }
    }
    if (encodeError) {
      throw encodeError.cause
    }
  })
  const replies = queued.map((_, index) =>
    issue(async session => {
      const command = encoded[index]
      if (!command) {
        return null // `written` rejects the call.
      }
      const value = await runEncoded(session, command)
      // Read here: a later HELLO of the same pipeline moves the version.
      const reply = decodeReply(
        value,
        session.protocolVersion,
        session.server.profile,
        typeMapping,
      )
      onSuccess(queued[index])
      return reply
    }),
  )
  const [, decoded] = await Promise.all([written, Promise.all(replies)])
  return decoded as NodeRedisReply[]
}

/**
 * Execute a tokenised command on a session and return its raw {@link RedisValue}
 * (callers decode it to the node-redis-correct shape). A multi-target
 * (UN)SUBSCRIBE's value is its first confirmation; messages never flow here
 * (pub/sub uses the dedicated push-draining session).
 *
 * Runs the reply's `afterReply` step, as the wire does. Nothing reads the push
 * queue of a non-pub/sub session, so `sendCommand(['MONITOR'])` resolves `OK`
 * but its feed lines are never surfaced — the facade has no `monitor()`.
 */
/** node-redis' default `maxCommandRedirections`. */
const MAX_COMMAND_REDIRECTIONS = 16

function isRedirect(value: RedisValue): value is RedisErrorValue {
  return (
    value?.kind === 'error' && (value.code === 'ASK' || value.code === 'MOVED')
  )
}

/** What node-redis' cluster client gives up with; older ones, the redirect. */
function throwTooManyRedirections(redirect: RedisErrorValue): void {
  const { MaxCommandRedirectionsError, SimpleError } = redisErrors()
  if (MaxCommandRedirectionsError) {
    throw new MaxCommandRedirectionsError(
      new SimpleError(redisErrorText(redirect)),
    )
  }
}

async function runOnSession(
  session: ClientSession,
  args: NodeRedisCommandArgument[],
): Promise<RedisValue> {
  return runEncoded(session, encodeArguments(args))
}

/** {@link runOnSession} for a command already through {@link encodeArguments}. */
async function runEncoded(
  session: ClientSession,
  [name, ...rest]: Buffer[],
): Promise<RedisValue> {
  const result = await session.execute(name, rest)
  result.options?.afterReply?.()
  const { close, disconnect, omitReply, dropOutput, incomplete } =
    result.options ?? {}
  const closes = close || disconnect
  if (closes) {
    session.disconnect()
  }
  if (incomplete || dropOutput || (closes && omitReply)) {
    // The connection closed before the reply, or in the middle of it.
    throw socketClosedError()
  }
  return result.value
}

/** The command's arguments as node-redis' encoder takes them (name at 0). */
function encodeArguments(args: readonly NodeRedisCommandArgument[]): Buffer[] {
  if (args.length === 0) {
    throw new Error('command requires at least a name')
  }
  return args.map((arg, index) => toBuffer(arg, index))
}

/**
 * Deliberately narrower than the shared `toRedisArgument`, which also accepts
 * `number` for {@link InMemoryRedisClient}. `@redis/client`'s encoder takes
 * `string | Buffer` and nothing else, so a facade that coerced anything wider
 * would green-light test code that throws against the real client.
 *
 * `Buffer.from` alone is not narrow enough: it happily converts arrays and
 * TypedArrays that node-redis rejects. Hence the explicit check, whose message
 * mirrors the encoder's.
 *
 * A `Buffer` is copied, since commands store their arguments (#709). That
 * happens here, when the command is written, and not when it is issued or
 * queued: node-redis encodes that late too, so a change the caller makes
 * before then is sent.
 */
function toBuffer(arg: NodeRedisCommandArgument, index = 0): Buffer {
  if (typeof arg !== 'string' && !Buffer.isBuffer(arg)) {
    throw new TypeError(
      `"arguments[${index}]" must be of type "string | Buffer", got ${typeof arg} instead.`,
    )
  }
  return Buffer.from(arg)
}

/** Run a pub/sub command; the server refusing it rejects, as node-redis. */
async function runPubSub(
  session: ClientSession,
  args: NodeRedisCommandArgument[],
): Promise<void> {
  const reply = await runOnSession(session, args)
  if (reply.kind === 'error') {
    throw new (redisErrors().SimpleError)(redisErrorText(reply))
  }
}

/** The set a listener registered with `bufferMode` belongs to. */
function listenerSet<T extends boolean>(
  listeners: PubSubListeners,
  bufferMode: T | undefined,
): Set<NodeRedisPubSubListener<T>> {
  const set = bufferMode ? listeners.buffers : listeners.strings
  return set as unknown as Set<NodeRedisPubSubListener<T>>
}

/** Adds `listener` under `key`; false when it was already there. */
function addListener<T extends boolean>(
  map: Map<string, PubSubListeners>,
  key: string,
  listener: NodeRedisPubSubListener<T>,
  bufferMode: T | undefined,
): boolean {
  const listeners = map.get(key) ?? { strings: new Set(), buffers: new Set() }
  const set = listenerSet(listeners, bufferMode)
  if (set.has(listener)) {
    return false
  }
  set.add(listener)
  map.set(key, listeners)
  return true
}

/** Removes `listener` under `key`, and `key` once it has no listener left. */
function removeListener<T extends boolean>(
  map: Map<string, PubSubListeners>,
  key: string,
  listener: NodeRedisPubSubListener<T>,
  bufferMode: T | undefined,
): void {
  const listeners = map.get(key)
  if (!listeners) {
    return
  }
  listenerSet(listeners, bufferMode).delete(listener)
  if (listeners.strings.size === 0 && listeners.buffers.size === 0) {
    map.delete(key)
  }
}

/** Whether removing `listener` would leave another one. */
function hasOtherListener<T extends boolean>(
  listeners: PubSubListeners | undefined,
  listener: NodeRedisPubSubListener<T>,
  bufferMode: T | undefined,
): boolean {
  if (!listeners) {
    return false
  }
  const own = listenerSet(listeners, bufferMode).has(listener) ? 1 : 0
  return listeners.strings.size + listeners.buffers.size > own
}

/** A channel or pattern as the listener maps key it (pushes decode to text). */
function pubSubName(name: NodeRedisCommandArgument): string {
  return Buffer.isBuffer(name) ? name.toString() : name
}

// --- node-redis argument forms ----------------------------------------------
//
// Each mirrors the `parseCommand` of the node-redis v6 command it serves
// (`@redis/client/dist/lib/commands/*.js`), so a facade method sends the
// argument list the real client would. Values pass through untouched except
// numbers, which node-redis stringifies; anything else non-string reaches
// toBuffer(), which rejects it as node-redis' encoder does.

type CommandMethod = (...args: unknown[]) => unknown

/** The hand-written method `prototype` has for the command, if any. */
function curatedMethod(
  prototype: object,
  name: string,
): CommandMethod | undefined {
  const method: unknown = Object.getOwnPropertyDescriptor(
    prototype,
    name,
  )?.value
  return typeof method === 'function' ? (method as CommandMethod) : undefined
}

/**
 * The arguments of a curated method in node-redis' own signature, so that
 * node-redis' parser takes them, or `undefined` for a form only the curated
 * method knows. The facade's extras are the rest arguments of the variadic
 * methods (`sAdd(key, 'a', 'b')`) and `set()`'s raw trailing ones (`set(key,
 * value, 'EX', '10')`).
 */
function nodeRedisForm(name: string, args: unknown[]): unknown[] | undefined {
  switch (name) {
    case 'del':
    case 'exists':
      return args.length > 1 ? [args.flat()] : args
    case 'lPush':
    case 'rPush':
    case 'sAdd':
      return args.length > 2 ? [args[0], args.slice(1).flat()] : args
    case 'set':
      return args.slice(2).some(isPlainKey) ? undefined : args
    default:
      return args
  }
}

function isArgumentList(
  value: unknown,
): value is readonly NodeRedisCommandArgument[] {
  return Array.isArray(value)
}

/** node-redis' `pushVariadicArguments`, over each of the method's arguments. */
function variadicArguments(
  values: readonly NodeRedisVariadicArgument[],
): NodeRedisCommandArgument[] {
  const out: NodeRedisCommandArgument[] = []
  for (const value of values) {
    if (isArgumentList(value)) {
      out.push(...value)
    } else {
      out.push(value)
    }
  }
  return out
}

/** node-redis stringifies a number argument; everything else passes as is. */
function numberArgument<T>(value: T | number): T | string {
  return typeof value === 'number' ? value.toString() : value
}

function setArguments(
  key: NodeRedisCommandArgument,
  value: NodeRedisCommandArgument | number,
  rest: readonly (NodeRedisCommandArgument | NodeRedisSetOptions | undefined)[],
): NodeRedisCommandArgument[] {
  const args: NodeRedisCommandArgument[] = ['SET', key, numberArgument(value)]
  for (const item of rest) {
    if (item === undefined) {
      continue
    }
    if (typeof item === 'string' || Buffer.isBuffer(item)) {
      args.push(item)
    } else {
      args.push(...setOptionArguments(item))
    }
  }
  return args
}

function setOptionArguments(
  options: NodeRedisSetOptions,
): NodeRedisCommandArgument[] {
  const args: NodeRedisCommandArgument[] = []
  const { expiration } = options
  if (expiration) {
    if (typeof expiration === 'string') {
      args.push(expiration)
    } else if (expiration.type === 'KEEPTTL') {
      args.push('KEEPTTL')
    } else {
      args.push(expiration.type, expiration.value.toString())
    }
  } else if (options.EX !== undefined) {
    args.push('EX', options.EX.toString())
  } else if (options.PX !== undefined) {
    args.push('PX', options.PX.toString())
  } else if (options.EXAT !== undefined) {
    args.push('EXAT', options.EXAT.toString())
  } else if (options.PXAT !== undefined) {
    args.push('PXAT', options.PXAT.toString())
  } else if (options.KEEPTTL) {
    args.push('KEEPTTL')
  }
  if (options.condition) {
    args.push(options.condition)
    if (options.matchValue !== undefined) {
      args.push(options.matchValue)
    }
  } else if (options.NX) {
    args.push('NX')
  } else if (options.XX) {
    args.push('XX')
  }
  if (options.GET) {
    args.push('GET')
  }
  return args
}

/**
 * node-redis' `parseMSetArguments`. Unlike `set()` / `hSet()` it does not
 * stringify numbers: they reach the encoder, whose `TypeError` rejects the
 * call (#490).
 */
function mSetArguments(
  toSet: NodeRedisMSetArguments,
): NodeRedisCommandArgument[] {
  const args: NodeRedisCommandArgument[] = []
  if (Array.isArray(toSet)) {
    if (toSet.length === 0) {
      throw new Error('empty toSet Argument')
    }
    if (Array.isArray(toSet[0])) {
      for (const [key, value] of toSet as readonly (readonly [
        NodeRedisCommandArgument,
        NodeRedisCommandArgument,
      ])[]) {
        args.push(key, value)
      }
    } else {
      const flat = toSet as readonly NodeRedisCommandArgument[]
      for (let i = 0; i < flat.length; i += 2) {
        args.push(flat[i], flat[i + 1])
      }
    }
    return args
  }
  for (const [key, value] of Object.entries(
    toSet as Record<string, NodeRedisCommandArgument>,
  )) {
    args.push(key, value)
  }
  return args
}

/** HSET's field/value list: node-redis' `pushMap` / `pushTuples` / `pushObject`. */
function hashFieldArguments(
  fields: NodeRedisHashValue | NodeRedisHashFields,
  value: NodeRedisHashValue | undefined,
): NodeRedisCommandArgument[] {
  if (
    typeof fields === 'string' ||
    typeof fields === 'number' ||
    Buffer.isBuffer(fields)
  ) {
    return [numberArgument(fields), numberArgument(value as NodeRedisHashValue)]
  }
  const args: NodeRedisCommandArgument[] = []
  if (fields instanceof Map) {
    for (const [field, fieldValue] of fields) {
      args.push(numberArgument(field), numberArgument(fieldValue))
    }
    return args
  }
  if (Array.isArray(fields)) {
    const pushTuples = (tuples: readonly unknown[]): void => {
      for (const tuple of tuples) {
        if (Array.isArray(tuple)) {
          pushTuples(tuple)
        } else {
          args.push(numberArgument(tuple as NodeRedisHashValue))
        }
      }
    }
    pushTuples(fields)
    return args
  }
  const object = fields as Record<string, NodeRedisHashValue>
  for (const field of Object.keys(object)) {
    args.push(field, numberArgument(object[field]))
  }
  return args
}

function zAddOptionArguments(
  options: NodeRedisZAddOptions | undefined,
): NodeRedisCommandArgument[] {
  const args: NodeRedisCommandArgument[] = []
  if (options?.condition) {
    args.push(options.condition)
  } else if (options?.NX) {
    args.push('NX')
  } else if (options?.XX) {
    args.push('XX')
  }
  if (options?.comparison) {
    args.push(options.comparison)
  } else if (options?.LT) {
    args.push('LT')
  } else if (options?.GT) {
    args.push('GT')
  }
  if (options?.CH) {
    args.push('CH')
  }
  return args
}

function isPlainKey(key: unknown): key is NodeRedisCommandArgument {
  return typeof key === 'string' || Buffer.isBuffer(key)
}

/** node-redis' `parseZKeysArguments`: numkeys, the keys, then any `WEIGHTS`. */
function zKeysArguments(keys: NodeRedisZKeys): NodeRedisCommandArgument[] {
  if (Array.isArray(keys)) {
    const list = keys as readonly (
      NodeRedisCommandArgument | NodeRedisZKeyAndWeight
    )[]
    const args: NodeRedisCommandArgument[] = [list.length.toString()]
    if (list.length === 0) {
      return args
    }
    if (isPlainKey(list[0])) {
      args.push(...(list as readonly NodeRedisCommandArgument[]))
      return args
    }
    const weighted = list as readonly NodeRedisZKeyAndWeight[]
    args.push(...weighted.map(({ key }) => key), 'WEIGHTS')
    args.push(...weighted.map(({ weight }) => doubleArgument(weight)))
    return args
  }
  if (isPlainKey(keys)) {
    return ['1', keys]
  }
  const { key, weight } = keys as NodeRedisZKeyAndWeight
  return ['1', key, 'WEIGHTS', doubleArgument(weight)]
}

/**
 * node-redis' `PubSub` delivery: `Buffer` listeners first, then string ones. The
 * message of `__redis__:invalidate` is a list of keys, or null after a flush.
 */
function notify(
  listeners: PubSubListeners | undefined,
  message: NodeRedisReply,
  channel: NodeRedisReply,
): void {
  if (!listeners) {
    return
  }
  for (const listener of listeners.buffers) {
    listener(message as Buffer, channel as Buffer)
  }
  if (listeners.strings.size === 0) {
    return
  }
  const text = Array.isArray(message)
    ? message.map(String)
    : message === null
      ? null
      : String(message)
  for (const listener of listeners.strings) {
    listener(text as string, String(channel))
  }
}

// --- reply decoding --------------------------------------------------------
//
// node-redis leaves most replies untransformed, and the shared RedisValue →
// native JS decoder already matches what it hands back: bulk-string → utf8
// string, integer → number, array/set → array, plus the protocol-dependent
// kinds (map, map-pairs, flat-pairs, double, big-number, boolean) in whichever
// shape the negotiated RESP version puts on the wire. So the curated methods
// are thin coercions over that decoder rather than per-command reply tables —
// uncommon commands get the same native shapes via sendCommand. The exceptions
// are the few curated methods node-redis *does* transform, which decode through
// their own helper: `hGetAll` builds an object on both protocols (#414).

/**
 * How this facade reads a {@link RedisValue}, and therefore where it diverges
 * from `IN_MEMORY_DECODE_OPTIONS`. Exported so a test can assert the two apart —
 * the divergences are deliberate, and a silent re-convergence is the failure
 * mode worth catching.
 */
export const NODE_REDIS_DECODE_OPTIONS: ClientDecodeOptions &
  ReturnNestedErrors = {
  // node-redis decodes a RESP2 `:` integer with plain JS number arithmetic, so
  // it is always a `number` (precision loss past 2^53 included) — never a
  // bigint. Only the RESP3 `(` BIG_NUMBER type yields a bigint.
  narrowBigInt: 'always',
  // node-redis routes a push frame by its type tag and hands listeners only the
  // payload, so the tag is not part of the decoded reply.
  pushShape: 'items',
  // Surface node-redis' own server-error class — `SimpleError`, a subclass of
  // `ErrorReply`, on v5+ — so both `instanceof ErrorReply` (the documented
  // idiom) and the concrete class match real node-redis.
  error: text => new (redisErrors().SimpleError)(text),
  // node-redis decodes an error element of an array or map in place — so
  // `EVAL "return {1, redis.error_reply('x')}" 0` resolves
  // `[1, SimpleError('ERR x')]` — and only a top-level error rejects (#510).
  nestedErrors: 'return',
  parseDouble: parseNodeRedisDouble,
}

/**
 * A double as node-redis reads its text, at either protocol: the nearest
 * `number`. Before 6.2.1 its RESP3 decoder added the digits up in floating point,
 * often an ulp or more off (#636).
 */
function parseNodeRedisDouble(text: string): number {
  return Number(text.replace(/inf$/, 'Infinity'))
}

function noop(): void {}

/**
 * Decode a reply the caller hands back whole. `respVersion` is the version the
 * connection served it under — it decides the protocol-dependent shapes — so it
 * is never defaulted.
 */
function decodeReply(
  value: RedisValue,
  respVersion: RespVersion,
  profile: CompatibilityProfile,
  typeMapping?: NodeRedisTypeMapping,
): NodeRedisReply {
  if (typeMapping) {
    return decodeWithTypeMapping(
      nodeRedisCommandSet(requireRedis())?.Decoder,
      value,
      { version: respVersion, profile },
      typeMapping,
    ) as NodeRedisReply
  }
  return decodeRedisValue(value, {
    ...NODE_REDIS_DECODE_OPTIONS,
    version: respVersion,
    profile,
  })
}

/**
 * Decode a reply a curated method immediately narrows to a scalar (or a flat
 * string array). None of the commands behind those methods replies with a kind
 * whose shape the protocol decides — no `map`, `double`, pair, `boolean` or
 * `big-number` reaches here — so the pinned version is unobservable, and the
 * `asNumber` / `asString` coercions on top of it stay honest.
 *
 * Adding a curated method for a command that *does* reply with one of those:
 * do not reach for this, and do not reach for `decodeReply` either. Ask what
 * node-redis' own `transformReply` for that command produces. Usually it
 * normalises, so the method is protocol-*independent* — real `zScore()` is a
 * number at RESP2 as well as RESP3, and `hGetAll()` an object at both — which
 * means decoding the reply's own kind directly, as {@link decodeMapReply}
 * does, not passing the live version to a decoder that would then follow it.
 */
function decodeScalarReply(value: RedisValue): NodeRedisReply {
  return decodeRedisValue(value, { ...NODE_REDIS_DECODE_OPTIONS, version: 2 })
}

/**
 * Decode a map reply for a curated method that presents it as an object on
 * *both* protocols, the way node-redis' `transformReply` does — see #414.
 * Entries still decode under the connection's own version, so only the
 * container shape is pinned.
 *
 * Nothing else is coerced into an object. An `error` — what a wrong-type key
 * replies with — goes through the ordinary decoder and throws, as real
 * node-redis' `hGetAll()` does at both protocols; swallowed into `{}` it would
 * be indistinguishable from a missing key. Any other kind (a `+QUEUED` after a
 * raw `MULTI`, say) fails loudly the way `asNumber` does, rather than resolving
 * to a string typed as an object.
 */
function decodeMapReply(
  value: RedisValue,
  respVersion: RespVersion,
): { [key: string]: NodeRedisReply } {
  const options = { ...NODE_REDIS_DECODE_OPTIONS, version: respVersion }
  if (value.kind === 'map' || value.kind === 'map-pairs') {
    return decodeRedisMapEntries(value.entries, options)
  }
  if (value.kind === 'error') {
    decodeRedisValue(value, options) // throws the reply's own error
  }
  throw new RedisCommandError(`expected a map reply, got ${value.kind}`)
}

/**
 * Decode a `WITHSCORES` reply into node-redis' `{ value, score }` members, the
 * same objects on both protocols (its `transformSortedSetReply`): the member a
 * string and the score a number, `±Infinity` included. An `error` throws the reply's own
 * error; an empty `array` (nothing in range) is no members; anything else
 * fails loudly, as {@link decodeMapReply} does.
 */
function decodeSortedSetReply(
  value: RedisValue,
  respVersion: RespVersion,
  profile: CompatibilityProfile,
): NodeRedisZMember[] {
  const options = {
    ...NODE_REDIS_DECODE_OPTIONS,
    version: 3 as const,
    profile,
  }
  if (value.kind === 'flat-pairs') {
    return value.entries.map(([member, score]) => ({
      value: String(decodeRedisValue(member, options)),
      score: Number(decodeRedisValue(score, options)),
    }))
  }
  if (value.kind === 'array' && value.items.length === 0) {
    return []
  }
  if (value.kind === 'error') {
    decodeRedisValue(value, options) // throws the reply's own error
  }
  throw new RedisCommandError(`expected a sorted-set reply, got ${value.kind}`)
}

function asNumber(value: RedisValue): number {
  const reply = decodeScalarReply(value)
  if (typeof reply === 'number') {
    return reply
  }
  if (typeof reply === 'bigint') {
    return Number(reply)
  }
  throw new RedisCommandError(`expected an integer reply, got ${typeof reply}`)
}

function asString(value: RedisValue): string {
  const reply = decodeScalarReply(value)
  return typeof reply === 'string' ? reply : String(reply)
}

function asStringOrNull(value: RedisValue): string | null {
  const reply = decodeScalarReply(value)
  if (reply === null) {
    return null
  }
  if (Buffer.isBuffer(reply)) {
    return reply.toString('utf8')
  }
  return typeof reply === 'string' ? reply : String(reply)
}

function asStringArray(value: RedisValue): string[] {
  const reply = decodeScalarReply(value)
  if (!Array.isArray(reply)) {
    return []
  }
  return reply.map(item =>
    Buffer.isBuffer(item) ? item.toString('utf8') : String(item),
  )
}

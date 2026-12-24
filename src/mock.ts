import { createBackend, type Backend } from './backend'
import {
  serveCluster,
  type RedisCluster,
  type RedisClusterNodeHandle,
} from './cluster-server'
import type { CompatibilitySpec } from './core/compatibility'
import { connectableHost, formatHostPort } from './core/network-address'
import { Resp2Server } from './core/transports/resp2/server'
import type { Logger } from './logger'
import { MockFaults } from './mock-faults'
import {
  MockInspector,
  type BlockedClient,
  type CommandListener,
  type RecordedCommand,
  type WatchedKey,
} from './mock-inspector'
import type { SeedEntry } from './seed'
import type { EnableDebugCommand, RedisServerState } from './state'

export type RedisAddress = { host: string; port: number }

/** What every factory of a listening server takes. */
type TcpServerOptions = {
  /**
   * Address or host name to bind. Defaults to `127.0.0.1` (loopback only); a
   * wildcard (`0.0.0.0`, `::`) accepts connections on every interface.
   */
  host?: string
  /**
   * Whether clients may run DEBUG (Redis' `enable-debug-command`): `yes`,
   * `local` (loopback clients) or `no`, the default. Always on for Redis 6.2.
   */
  enableDebugCommand?: EnableDebugCommand
  compatibility?: CompatibilitySpec
  /**
   * Valkey's `--availability-zone` (8.0+ profiles), which CONFIG GET and HELLO
   * report; every node of a cluster gets it.
   */
  availabilityZone?: string
  /**
   * Password of the server (Redis' `requirepass`, which CONFIG SET changes);
   * every node of a cluster gets it. Clients must be given it as well: no
   * address or URL carries it.
   */
  requirepass?: string
  /**
   * How many Lua instructions a script or function may run before it is ended
   * with an error, 1 to 4294967295. Defaults to 50,000,000. Real servers have
   * no such limit: `lua-time-limit` is a time, and ends nothing.
   */
  luaInstructionLimit?: number
  /**
   * Makes the random answers (`SPOP`, `SRANDMEMBER`, `RANDOMKEY`, `HRANDFIELD`,
   * `ZRANDMEMBER`, Lua's `math.random`, ...) repeat: servers with the same seed
   * answer the same commands the same. An integer from 0 to 4294967295. Unset
   * by default: random, and `math.random` as on a real server.
   */
  randomSeed?: number
  logger?: Pick<Logger, 'error'>
}

export type CreateRedisServerOptions = TcpServerOptions & {
  /** Port to bind. Defaults to `0` (OS-assigned free port). */
  port?: number
  /** Logical database count. Defaults to 16, matching real Redis. */
  databaseCount?: number
}

export type CreateRedisServerClusterOptions = TcpServerOptions & {
  /** Build a (listening) cluster instead of a standalone server. */
  cluster: RedisMockClusterOptions
  /** Cluster base port. Defaults to `0` (each node OS-assigned). */
  basePort?: number
  /** Databases per cluster node. Defaults to 1. */
  databasesPerNode?: number
}

export type RedisServerHandle = {
  host: string
  port: number
  /** The data and settings of the server; `server` is its TCP listener. */
  state: RedisServerState
  server: Resp2Server
  close(): Promise<void>
}

/** The transport-free backend the options of any TCP factory describe. */
function createTcpBackend(options: CreateRedisMockOptions): Backend {
  const { cluster } = options
  return createBackend({
    cluster: cluster && {
      masters: cluster.masters,
      replicas: cluster.replicas,
      basePort: options.basePort ?? 0,
    },
    databaseCount: cluster ? options.databasesPerNode : options.databaseCount,
    host: options.host,
    enableDebugCommand: options.enableDebugCommand,
    compatibility: options.compatibility,
    availabilityZone: options.availabilityZone,
    requirepass: options.requirepass,
    luaInstructionLimit: options.luaInstructionLimit,
    randomSeed: options.randomSeed,
  })
}

async function listenStandalone(
  backend: Backend,
  options: CreateRedisMockOptions,
): Promise<RedisServerHandle> {
  const { state, executor } = backend.nodes[0]
  const server = new Resp2Server({
    server: state,
    executor,
    logger: options.logger,
    host: options.host,
  })
  await server.listen(options.port ?? 0)

  return {
    host: connectableHost(server.host),
    port: server.getPort(),
    state,
    server,
    close: () => server.close(),
  }
}

async function listenCluster(
  backend: Backend,
  options: CreateRedisMockOptions,
): Promise<RedisCluster> {
  const cluster = serveCluster(backend, options)
  await cluster.listen()
  return cluster
}

/**
 * Runs a real, **listening** Redis server you connect a normal client library
 * to. Standalone by default (one {@link RedisServerState} + executor +
 * {@link Resp2Server}, 16 databases); pass `cluster` to build and start a whole
 * cluster instead — the returned {@link RedisCluster} is already listening.
 *
 * For tests prefer {@link createRedisMock}, which wraps this and adds seeding,
 * reset-between-tests, and an in-process socketless client. Drop to
 * `js-redis-server/core` only when you need to assemble the pipeline by hand.
 *
 * @see {@link createRedisMock} — the test-mock facade (use this for test suites)
 */
export function createRedisServer(
  options?: CreateRedisServerOptions,
): Promise<RedisServerHandle>
export function createRedisServer(
  options: CreateRedisServerClusterOptions,
): Promise<RedisCluster>
export async function createRedisServer(
  options: CreateRedisMockOptions = {},
): Promise<RedisServerHandle | RedisCluster> {
  const backend = createTcpBackend(options)
  return options.cluster
    ? listenCluster(backend, options)
    : listenStandalone(backend, options)
}

export type RedisMockClusterOptions = {
  masters: number
  replicas?: number
}

export type CreateRedisMockOptions = TcpServerOptions & {
  /** When set, builds a cluster mock instead of a standalone one. */
  cluster?: RedisMockClusterOptions
  /** Standalone-only: logical database count (defaults to 16). */
  databaseCount?: number
  /** Standalone bind port. Defaults to `0` (OS-assigned). */
  port?: number
  /** Cluster base port. Defaults to `0` (each node OS-assigned). */
  basePort?: number
  /** Cluster-only: databases per node (defaults to 1). */
  databasesPerNode?: number
  /**
   * Keep every command the clients send, for {@link RedisMock.commands}. Off by
   * default: the list grows until {@link RedisMock.reset}.
   */
  recordCommands?: boolean
}

/**
 * Friendly test-mock facade over a standalone server or a cluster. Exposes
 * connection helpers, seeding, reset-between-tests, and escape hatches to the
 * underlying state/nodes for power users.
 *
 * Need a socketless in-process client (no TCP, no RESP)? Use the standalone
 * {@link createInMemoryClient} builder instead.
 */
export interface RedisMock {
  readonly host: string
  readonly port: number
  readonly url: string
  /**
   * Node addresses as `{ host, port }[]` — a single entry for standalone mocks,
   * every node for cluster mocks. Client-agnostic: index `[0]` for a single
   * client, or pass the whole array to a cluster client. They follow
   * `CONFIG SET port`; `port` and `url` are those at startup.
   *
   * @example new Redis(mock.addresses()[0])         // ioredis, standalone
   * @example new Redis.Cluster(mock.addresses())    // ioredis, cluster
   */
  addresses(): RedisAddress[]
  /**
   * Preload keys. Each entry replaces its key, value and TTL; a batch with an
   * invalid entry is rejected without writing any of it.
   */
  seed(entries: readonly SeedEntry[]): Promise<void>
  /** Clear the data of every database, on every node, as `FLUSHALL` does. */
  flush(): Promise<void>
  /**
   * {@link RedisMock.flush}, and also put the `CONFIG SET` parameters back to
   * their startup values (a moved `port` included), empty the script cache,
   * forget the saved RDB file (`SAVE`, `BGSAVE`, `DEBUG RELOAD`), remove the
   * users `ACL SETUSER` made, closing their connections, lift a `CLIENT PAUSE`,
   * put a moved clock back to the real time and forget what
   * {@link RedisMock.failNext} and {@link RedisMock.delay} set and what
   * {@link RedisMock.commands} recorded.
   */
  reset(): Promise<void>
  /**
   * Move the mock's clock `ms` milliseconds ahead, on every node, without
   * waiting: keys and hash fields expire, blocking commands and `CLIENT PAUSE`
   * time out, idle times grow. The clock runs on from there. Resolves once the
   * expired keys are removed. Only a command that has reached the mock is
   * timed out.
   */
  advanceTime(ms: number): Promise<void>
  /**
   * Like {@link RedisMock.advanceTime}, to a Unix time in milliseconds or a
   * `Date`. It may be in the past: deadlines keep their time, so they are
   * further away then.
   */
  setTime(time: number | Date): Promise<void>
  /**
   * Answer the next `command` of any client, on any node, with `error` instead
   * of running it. Calls add up: two make the next two fail. `command` is a
   * name (`GET`, `CONFIG`) or `container|subcommand` (`CONFIG|GET`), in any
   * case; `error` is the error's code and message, `ERR` being the code when it
   * does not start with one.
   *
   * It acts where a real server refuses a command (`LOADING`, `BUSY`): in
   * `MULTI` the command is not queued and `EXEC` aborts, in a script the
   * `redis.call()` fails. A command refused for another reason (`NOAUTH`,
   * `MOVED`, a wrong number of arguments) is not the next one.
   *
   * @example mock.failNext('GET', 'LOADING Redis is loading the dataset in memory')
   */
  failNext(command: string, error: string): void
  /**
   * From now on, send the reply to each `command` (named as for
   * {@link RedisMock.failNext}) `ms` milliseconds of real time late. The command
   * runs at once and other clients are served meanwhile; later commands of the
   * same connection wait. Commands that a script or `EXEC` runs are not delayed:
   * delay `EVAL` or `EXEC`. `0` ends the delay and sends the replies it holds.
   */
  delay(command: string, ms: number): void
  /**
   * The commands the clients sent since the mock was created or last
   * {@link RedisMock.reset}, on every node, in the order the mock took them.
   * Throws unless the mock was created with `recordCommands: true`.
   *
   * It is what the clients sent, whatever the answer: refused and unknown
   * commands, a library's own (`HELLO`, `CLIENT SETINFO`) and passwords
   * (`AUTH`) included. What a script or `EXEC` runs is not in it; the commands
   * queued in `MULTI` are, once.
   */
  commands(): RecordedCommand[]
  /**
   * Call `listener` with each command a client sends, as
   * {@link RedisMock.commands} would record it, just before it runs. Needs no
   * option. Returns a function that removes the listener.
   */
  on(event: 'command', listener: CommandListener): () => void
  /**
   * The clients that wait in a blocking command (`BLPOP`, `XREAD BLOCK`,
   * `WAIT`, ...) now, on every node. In `MULTI` and in scripts such a command
   * does not block. A promise, so that a client which a write or the clock has
   * just woken is out of the list.
   */
  blockedClients(): Promise<BlockedClient[]>
  /**
   * The keys under `WATCH` now, one entry per client and key, on every node.
   * A write to a watched key ends all watches of its client, whose `EXEC` is
   * bound to fail. {@link RedisMock.flush}, `FLUSHALL`, `FLUSHDB` and `SWAPDB`
   * make the `EXEC` fail too, but the client keeps its watches until then.
   */
  watchedKeys(): WatchedKey[]
  /**
   * Resolves once a client is blocked on `key`, in any database: at once when
   * one is already. Write to the key after it, and the client is served.
   * Rejects when the mock is closed, or closes before that.
   *
   * @example
   * const job = consumer.blpop('jobs', 0)
   * await mock.waitForBlocked('jobs')
   * await producer.rpush('jobs', 'a')
   */
  waitForBlocked(key: string | Buffer): Promise<void>
  /**
   * Drop every client connection, on every node, as a network failure does:
   * blocked commands, transactions and subscriptions end with it. The mock goes
   * on listening and keeps its data, so clients can reconnect at once. Resolves
   * once the connections are closed.
   */
  disconnectClients(): Promise<void>
  /**
   * Stop the mock, dropping every client, and start it again on the ports it
   * started on (`url` stays valid). As after a clean restart of a real server,
   * the data, TTLs and functions are kept; the script cache, the `CONFIG SET`
   * parameters and the users `ACL SETUSER` made are not. It also starts a
   * closed mock again. Rejects, and leaves the mock closed, when another
   * process has taken a port meanwhile.
   */
  restart(): Promise<void>
  /**
   * Stop listening and drop every client. It never waits for clients to leave,
   * so `force` changes nothing: it only says so where the test relies on it.
   */
  close(options?: { force?: boolean }): Promise<void>
  /** Escape hatch: the underlying state (standalone mocks only). */
  readonly state?: RedisServerState
  /** Escape hatch: the underlying node handles (cluster mocks only). */
  readonly nodes?: readonly RedisClusterNodeHandle[]
}

/**
 * Creates a {@link RedisMock} — the entry point for test suites. Standalone by
 * default; pass `{ cluster: { masters } }` for a cluster mock. Adds seeding and
 * reset-between-tests on top of a real server/cluster.
 *
 * To run a long-running server a separate process connects to (a CLI, a dev
 * tool) rather than drive it from test code, use {@link createRedisServer}
 * instead (it takes the same `cluster` option).
 *
 * @see {@link createRedisServer} — run a real server/cluster without test helpers
 */
export async function createRedisMock(
  options: CreateRedisMockOptions = {},
): Promise<RedisMock> {
  const backend = createTcpBackend(options)
  if (options.cluster) {
    const cluster = await listenCluster(backend, options)
    return {
      ...mockFacade(
        backend,
        options,
        () => cluster.nodes.map(({ host, port }) => ({ host, port })),
        cluster,
      ),
      disconnectClients: () => cluster.disconnectClients(),
      nodes: cluster.nodes,
    }
  }

  const { host, state, server } = await listenStandalone(backend, options)
  return {
    // `state.port`, not the one at startup: CONFIG SET port moves the listener.
    ...mockFacade(backend, options, () => [{ host, port: state.port }], {
      restart: () => server.restart(() => backend.forgetProcessState()),
      close: () => server.close(),
    }),
    disconnectClients: () => server.disconnectClients(),
    state,
  }
}

/** Alternative name for the same factory; compatibility defaults are unchanged. */
export const createValkeyMock = createRedisMock

/** What a mock does the same way standalone and as a cluster. */
function mockFacade(
  backend: Backend,
  { recordCommands = false }: CreateRedisMockOptions,
  addresses: () => RedisAddress[],
  listener: Pick<RedisMock, 'restart' | 'close'>,
): Omit<RedisMock, 'disconnectClients' | 'state' | 'nodes'> {
  const [{ host, port }] = addresses()
  // The nodes of a cluster share one executor.
  const { executor } = backend.nodes[0]
  const faults = new MockFaults(executor)
  const inspector = new MockInspector(
    backend.nodes.map(({ state }) => state),
    executor,
    recordCommands,
  )
  return {
    host,
    port,
    url: `redis://${formatHostPort(host, port)}`,
    addresses,
    seed: entries => backend.seed(entries),
    flush: () => backend.flush(),
    reset: async () => {
      faults.clear()
      await backend.reset()
      inspector.clear()
    },
    advanceTime: ms => backend.moveTime(clock => clock.advance(ms)),
    setTime: time => backend.moveTime(clock => clock.setTime(time)),
    failNext: (command, error) => faults.failNext(command, error),
    delay: (command, ms) => faults.delay(command, ms),
    commands: () => inspector.commands(),
    on: (event, listener) => inspector.on(event, listener),
    blockedClients: () => inspector.blockedClients(),
    watchedKeys: () => inspector.watchedKeys(),
    waitForBlocked: key => inspector.waitForBlocked(key),
    restart: async () => {
      inspector.reopen()
      try {
        await listener.restart()
      } catch (err) {
        // A restart that fails leaves the mock closed.
        inspector.close()
        throw err
      }
    },
    close: () => {
      inspector.close()
      return listener.close()
    },
  }
}

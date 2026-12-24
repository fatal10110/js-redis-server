import { createRedisCommandExecutor } from './commands'
import { resetConfig } from './commands/config'
import {
  createRedisCluster,
  type RedisCluster,
  type RedisClusterNodeHandle,
} from './cluster-server'
import type { ServerClock } from './core/clock'
import type { CommandExecutor } from './core/command-executor'
import { connectableHost, formatHostPort } from './core/network-address'
import { Resp2Server } from './core/transports/resp2/server'
import { RedisServerState, type EnableDebugCommand } from './state'
import { seedCluster, seedStandalone, type SeedEntry } from './seed'
import type { Logger } from './logger'
import {
  resolveCompatibilityProfile,
  type CompatibilitySpec,
} from './core/compatibility'

const DEFAULT_DATABASE_COUNT = 16

export type RedisAddress = { host: string; port: number }

export type CreateRedisServerOptions = {
  /**
   * Address or host name to bind. Defaults to `127.0.0.1` (loopback only); a
   * wildcard (`0.0.0.0`, `::`) accepts connections on every interface.
   */
  host?: string
  /** Port to bind. Defaults to `0` (OS-assigned free port). */
  port?: number
  /** Logical database count. Defaults to 16, matching real Redis. */
  databaseCount?: number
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

export type CreateRedisServerClusterOptions = {
  /** Build a (listening) cluster instead of a standalone server. */
  cluster: RedisMockClusterOptions
  /**
   * Address or host name to bind. Defaults to `127.0.0.1` (loopback only); a
   * wildcard (`0.0.0.0`, `::`) accepts connections on every interface.
   */
  host?: string
  /** Cluster base port. Defaults to `0` (each node OS-assigned). */
  basePort?: number
  /** Databases per cluster node. Defaults to 1. */
  databasesPerNode?: number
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

export type RedisServerHandle = {
  host: string
  port: number
  /** The data and settings of the server; `server` is its TCP listener. */
  state: RedisServerState
  server: Resp2Server
  close(): Promise<void>
}

/** Build a standalone keyspace + command pipeline (no transport). */
function createStandalonePipeline(
  options: Pick<
    CreateRedisServerOptions,
    | 'databaseCount'
    | 'enableDebugCommand'
    | 'compatibility'
    | 'availabilityZone'
    | 'requirepass'
    | 'luaInstructionLimit'
    | 'randomSeed'
  >,
): {
  state: RedisServerState
  executor: CommandExecutor
} {
  const profile = resolveCompatibilityProfile(options.compatibility)
  const state = new RedisServerState({
    databaseCount: options.databaseCount ?? DEFAULT_DATABASE_COUNT,
    enableDebugCommand: options.enableDebugCommand,
    compatibility: profile,
    availabilityZone: options.availabilityZone,
    requirepass: options.requirepass,
    luaInstructionLimit: options.luaInstructionLimit,
    randomSeed: options.randomSeed,
  })
  return {
    state,
    executor: createRedisCommandExecutor({ compatibility: profile }),
  }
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
  options: CreateRedisServerOptions | CreateRedisServerClusterOptions = {},
): Promise<RedisServerHandle | RedisCluster> {
  if ('cluster' in options) {
    const cluster = createRedisCluster({
      masters: options.cluster.masters,
      replicasPerMaster: options.cluster.replicas ?? 0,
      basePort: options.basePort ?? 0,
      host: options.host,
      databasesPerNode: options.databasesPerNode,
      enableDebugCommand: options.enableDebugCommand,
      compatibility: options.compatibility,
      availabilityZone: options.availabilityZone,
      requirepass: options.requirepass,
      luaInstructionLimit: options.luaInstructionLimit,
      randomSeed: options.randomSeed,
      logger: options.logger,
    })
    await cluster.listen()
    return cluster
  }

  const { state, executor } = createStandalonePipeline(options)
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

export type RedisMockClusterOptions = {
  masters: number
  replicas?: number
}

export type CreateRedisMockOptions = {
  /** When set, builds a cluster mock instead of a standalone one. */
  cluster?: RedisMockClusterOptions
  /** Standalone-only: logical database count (defaults to 16). */
  databaseCount?: number
  /**
   * Address or host name to bind. Defaults to `127.0.0.1` (loopback only); a
   * wildcard (`0.0.0.0`, `::`) accepts connections on every interface.
   */
  host?: string
  /** Standalone bind port. Defaults to `0` (OS-assigned). */
  port?: number
  /** Cluster base port. Defaults to `0` (each node OS-assigned). */
  basePort?: number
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
   * users `ACL SETUSER` made, closing their connections, lift a `CLIENT PAUSE`
   * and put a moved clock back to the real time.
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
  close(): Promise<void>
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
  if (options.cluster) {
    return createClusterMock(options.cluster, options)
  }
  return createTcpStandaloneMock(options)
}

/** Alternative name for the same factory; compatibility defaults are unchanged. */
export const createValkeyMock = createRedisMock

async function createTcpStandaloneMock(
  options: CreateRedisMockOptions,
): Promise<RedisMock> {
  const { state, executor } = createStandalonePipeline(options)
  const server = new Resp2Server({
    server: state,
    executor,
    logger: options.logger,
    host: options.host,
  })
  await server.listen(options.port ?? 0)

  const address: RedisAddress = {
    host: connectableHost(server.host),
    port: server.getPort(),
  }

  return {
    host: address.host,
    port: address.port,
    url: `redis://${formatHostPort(address.host, address.port)}`,
    // Not `address.port`: CONFIG SET port moves the listener.
    addresses: () => [{ host: address.host, port: state.port }],
    seed: entries => seedStandalone(state, entries),
    flush: () => flushServers([state]),
    reset: () => resetServers([state]),
    advanceTime: ms => moveTime([state], clock => clock.advance(ms)),
    setTime: time => moveTime([state], clock => clock.setTime(time)),
    close: async () => {
      await server.close()
    },
    state,
  }
}

async function createClusterMock(
  cluster: RedisMockClusterOptions,
  options: CreateRedisMockOptions,
): Promise<RedisMock> {
  const built = createRedisCluster({
    masters: cluster.masters,
    replicasPerMaster: cluster.replicas ?? 0,
    basePort: options.basePort ?? 0,
    host: options.host,
    enableDebugCommand: options.enableDebugCommand,
    compatibility: options.compatibility,
    availabilityZone: options.availabilityZone,
    requirepass: options.requirepass,
    luaInstructionLimit: options.luaInstructionLimit,
    randomSeed: options.randomSeed,
    logger: options.logger,
  })

  await built.listen()

  const first = built.nodes[0]
  const servers = built.nodes.map(node => node.server)

  return {
    host: first.host,
    port: first.port,
    url: `redis://${formatHostPort(first.host, first.port)}`,
    addresses: () =>
      built.nodes.map(node => ({ host: node.host, port: node.port })),
    seed: entries => seedCluster(built, entries),
    flush: () => flushServers(servers),
    reset: () => resetServers(servers),
    advanceTime: ms => moveTime(servers, clock => clock.advance(ms)),
    setTime: time => moveTime(servers, clock => clock.setTime(time)),
    close: () => built.close(),
    nodes: built.nodes,
  }
}

async function flushServers(
  servers: readonly RedisServerState[],
): Promise<void> {
  await Promise.all(
    servers.map(server => server.runInTurn(() => server.flushAllDatabases())),
  )
}

/** Moves the clock the servers share, then expires what is due by it. */
async function moveTime(
  servers: readonly RedisServerState[],
  move: (clock: ServerClock) => void,
): Promise<void> {
  move(servers[0].clock)
  await Promise.all(
    servers.map(server => server.runInTurn(() => server.sweepExpired())),
  )
}

async function resetServers(
  servers: readonly RedisServerState[],
): Promise<void> {
  await Promise.all(
    servers.map(server =>
      server.runInTurn(async () => {
        server.flushAllDatabases()
        server.scriptCache.flush()
        // A pause left over would end by the moved clock, maybe hours away.
        server.clientPause.unpause()
        server.clock.reset()
        server.persistence.reset()
        await resetConfig(server)
      }),
    ),
  )
}

import { createRedisCommandExecutor } from '../commands'
import { buildClusterNodes } from '../cluster'
import type { CompatibilitySpec } from '../core/compatibility'
import {
  createVirtualConnection,
  type VirtualConnection,
} from '../core/transports/virtual-connection'
import { RedisServerState, type EnableDebugCommand } from '../state'
import { seedStandalone, seedCluster, type SeedEntry } from '../seed'
import { InMemoryNodeRegistry, type NodePipeline } from './node-registry'
import type {
  Redis as RedisClient,
  Cluster as RedisCluster,
  RedisOptions,
} from 'ioredis'
import type AbstractConnector from 'ioredis/built/connectors/AbstractConnector'

const DEFAULT_HOST = '127.0.0.1'
const DEFAULT_DATABASE_COUNT = 16
const DEFAULT_CLUSTER_BASE_PORT = 7000

type IoredisMockServerOptions = {
  /** Redis/Valkey version to emulate (defaults to `redis-8.0`). */
  compatibility?: CompatibilitySpec
  /** Allow DEBUG (Redis' `enable-debug-command`); defaults to `no`. */
  enableDebugCommand?: EnableDebugCommand
  /**
   * Makes the random answers (`SPOP`, `SRANDMEMBER`, `RANDOMKEY`, `HRANDFIELD`,
   * `ZRANDMEMBER`, Lua's `math.random`, ...) repeat: servers with the same seed
   * answer the same commands the same. An integer from 0 to 4294967295. Unset
   * by default: random, and `math.random` as on a real server.
   */
  randomSeed?: number
  /** Pre-populate the keyspace before the client connects. */
  seed?: readonly SeedEntry[]
}

export type CreateIoredisMockStandaloneOptions = IoredisMockServerOptions & {
  cluster?: false
  databaseCount?: number
}

export type CreateIoredisMockClusterOptions = IoredisMockServerOptions & {
  cluster: { masters: number; replicasPerMaster?: number }
}

export type CreateIoredisMockOptions =
  CreateIoredisMockStandaloneOptions | CreateIoredisMockClusterOptions

/**
 * A drop-in, socketless `ioredis` client (standalone or `Cluster`) backed by the
 * in-memory server pipeline. The **real** ioredis client drives a fake
 * `net.Socket` ({@link createVirtualConnection}) over real RESP, so reply
 * shaping, pipelines, `multi`, pub/sub, and `scanStream` all work for free — no
 * TCP socket and no port bind.
 *
 * Each client closes on its own, `duplicate()`s included, as clients of one real
 * server do; the in-memory server closes with the last of them.
 *
 * `ioredis` is an optional peer dependency, imported lazily, so the core stays
 * dependency-free.
 */
export function createIoredisMock(
  options: CreateIoredisMockClusterOptions,
): Promise<RedisCluster>
export function createIoredisMock(
  options?: CreateIoredisMockStandaloneOptions,
): Promise<RedisClient>
export function createIoredisMock(
  options?: CreateIoredisMockOptions,
): Promise<RedisClient | RedisCluster>
export async function createIoredisMock(
  options: CreateIoredisMockOptions = {},
): Promise<RedisClient | RedisCluster> {
  const ioredis = await loadIoredis()

  if (options.cluster) {
    return createClusterMock(ioredis, options.cluster, options)
  }

  const databaseCount = options.databaseCount || DEFAULT_DATABASE_COUNT
  return createStandaloneMock(ioredis, databaseCount, options)
}

/**
 * The slice of the lazily-imported `ioredis` module this mock uses. Typed via
 * the public `ioredis` types so the dynamic `import('ioredis')` stays
 * dependency-free at the package boundary.
 */
type IoredisModule = {
  Redis: new (options: RedisOptions) => RedisClient
  Cluster: typeof import('ioredis').Cluster
  AbstractConnector: typeof AbstractConnector
}

async function loadIoredis(): Promise<IoredisModule> {
  try {
    const mod = (await import('ioredis')) as unknown as IoredisModule & {
      default: IoredisModule['Redis']
    }
    return {
      // Before 5.2.5 ioredis exports its client class as the default only.
      Redis: mod.Redis ?? mod.default,
      Cluster: mod.Cluster,
      AbstractConnector: mod.AbstractConnector,
    }
  } catch {
    throw new Error(
      "createIoredisMock requires the optional peer dependency 'ioredis'; install it to use the ioredis mock",
    )
  }
}

/**
 * The set of virtual connections opened by a mock client. ioredis opens one (or
 * a few) per node and may reconnect, so closing must drain every tracked
 * connection, not just the latest.
 */
class VirtualConnectionTracker {
  private readonly connections = new Set<VirtualConnection>()

  open(
    pipeline: NodePipeline,
    address: { host: string; port: number },
  ): VirtualConnection {
    const connection = createVirtualConnection({
      state: pipeline.state,
      executor: pipeline.executor,
      nodeRole: pipeline.nodeRole,
      remoteAddress: address.host,
      remotePort: address.port,
    })
    this.connections.add(connection)
    void connection.done.finally(() => this.connections.delete(connection))
    return connection
  }

  async closeAll(): Promise<void> {
    const draining = [...this.connections].map(connection => {
      connection.close()
      return connection.done
    })
    this.connections.clear()
    await Promise.allSettled(draining)
  }
}

/**
 * Build the `Connector` class ioredis instantiates (`new Connector(options)`).
 * It resolves its own `options.host/port` against the registry and opens a
 * virtual connection to that node's in-memory pipeline. Closing over the
 * registry + tracker means `duplicate()` (same `Connector` reference) reuses the
 * same pipelines — the two clients share one keyspace + pub/sub broker.
 */
function buildConnectorClass(
  ioredis: IoredisModule,
  registry: InMemoryNodeRegistry,
  tracker: VirtualConnectionTracker,
) {
  type ConnectorOptions = {
    disconnectTimeout?: number
    host?: string
    port?: number
  }

  return class InMemoryConnector extends ioredis.AbstractConnector {
    private readonly host: string
    private readonly port: number

    constructor(options: unknown) {
      const opts = (options ?? {}) as ConnectorOptions
      super(opts.disconnectTimeout ?? 0)
      this.host = opts.host ?? DEFAULT_HOST
      this.port = opts.port ?? registry.nodes()[0]?.port ?? 0
    }

    connect(): Promise<AbstractConnector['stream']> {
      this.connecting = true
      const pipeline = registry.resolve(this.host, this.port)
      if (!pipeline) {
        return Promise.reject(
          new Error(
            `no in-memory node registered for ${this.host}:${this.port}`,
          ),
        )
      }

      const { clientSocket } = tracker.open(pipeline, {
        host: this.host,
        port: this.port,
      })
      this.stream = clientSocket as unknown as AbstractConnector['stream']
      return Promise.resolve(this.stream)
    }
  }
}

async function createStandaloneMock(
  ioredis: IoredisModule,
  databaseCount: number,
  {
    compatibility,
    enableDebugCommand,
    randomSeed,
    seed,
  }: IoredisMockServerOptions,
): Promise<RedisClient> {
  const state = new RedisServerState({
    databaseCount,
    enableDebugCommand,
    compatibility,
    randomSeed,
  })
  const executor = createRedisCommandExecutor({ compatibility })

  if (seed) {
    await seedStandalone(state, seed)
  }

  const registry = new InMemoryNodeRegistry()
  registry.register(DEFAULT_HOST, 6379, { state, executor })

  const tracker = new VirtualConnectionTracker()
  const Connector = buildConnectorClass(ioredis, registry, tracker)

  const redis = new ioredis.Redis({
    host: DEFAULT_HOST,
    port: 6379,
    Connector,
    lazyConnect: false,
    // No real socket = no real reconnect; a failed (post-close) connect must
    // not retry forever and keep the process alive.
    retryStrategy: () => null,
    maxRetriesPerRequest: 1,
  })

  closeWithLastClient(redis, () =>
    Promise.all([tracker.closeAll(), Promise.resolve(state.close())]),
  )
  return redis
}

async function createClusterMock(
  ioredis: IoredisModule,
  options: { masters: number; replicasPerMaster?: number },
  {
    compatibility,
    enableDebugCommand,
    randomSeed,
    seed,
  }: IoredisMockServerOptions,
): Promise<RedisCluster> {
  const built = buildClusterNodes({
    masters: options.masters,
    replicasPerMaster: options.replicasPerMaster ?? 0,
    basePort: DEFAULT_CLUSTER_BASE_PORT,
    enableDebugCommand,
    compatibility,
    randomSeed,
  })

  if (seed) {
    // buildClusterNodes exposes each node's state as `.state`; seedCluster wants
    // `.server` — same RedisServerState, just bridge the field name.
    await seedCluster(
      {
        topology: built.topology,
        nodes: built.nodes.map(node => ({ id: node.id, server: node.state })),
      },
      seed,
    )
  }

  const registry = new InMemoryNodeRegistry()
  for (const node of built.nodes) {
    registry.register(node.host, node.port, {
      state: node.state,
      executor: node.executor,
      nodeRole: node.role,
    })
  }

  const tracker = new VirtualConnectionTracker()
  const Connector = buildConnectorClass(ioredis, registry, tracker)

  const firstNode = built.nodes[0]
  const cluster = new ioredis.Cluster(
    [{ host: firstNode.host, port: firstNode.port }],
    {
      lazyConnect: false,
      // A bounded refresh timeout keeps a misconfigured cluster from hanging.
      slotsRefreshTimeout: 10000,
      redisOptions: {
        Connector,
        maxRetriesPerRequest: 1,
      },
      // No real sockets, so neither the cluster nor a lost node should keep
      // retrying — a closed mock must let the process exit.
      clusterRetryStrategy: () => null,
      clusterNodeRetryStrategy: () => null,
    },
  )
  connectSubscribersInMemory(cluster, Connector)

  closeWithLastClient(cluster, async () => {
    await tracker.closeAll()
    for (const link of built.replicationLinks) {
      link.close()
    }
    for (const node of built.nodes) {
      node.state.close()
    }
  })
  return cluster
}

type InMemoryConnectorClass = ReturnType<typeof buildConnectorClass>

/** The ioredis internals (5 and 6) behind a cluster client's subscriptions. */
type ClusterInternals = {
  subscriber: { subscriber: SubscriberInternals | null }
}
type SubscriberInternals = {
  options: RedisOptions
  connector: AbstractConnector
}

/**
 * Give a cluster client's subscriber connection the in-memory `Connector`.
 *
 * ioredis builds that connection itself (`ClusterSubscriber#selectSubscriber`)
 * from a few options of a pool node, `Connector` not among them, so it would
 * dial the node's address over TCP. No option reaches it, hence the accessor:
 * every subscriber connection is created unconnected (`lazyConnect`) and gets
 * its connector when it is assigned, before the first command connects it.
 *
 * ioredis starts the subscriber asynchronously, so patching right after the
 * constructor is early enough. `duplicate()` makes a client with a subscriber of
 * its own, which needs the same treatment.
 */
function connectSubscribersInMemory(
  cluster: RedisCluster,
  Connector: InMemoryConnectorClass,
): void {
  const { subscriber: clusterSubscriber } =
    cluster as unknown as ClusterInternals
  let current = clusterSubscriber.subscriber
  Object.defineProperty(clusterSubscriber, 'subscriber', {
    configurable: true,
    enumerable: true,
    get: () => current,
    set: (next: SubscriberInternals | null) => {
      if (next) {
        next.options.Connector = Connector
        next.connector = new Connector(next.options)
      }
      current = next
    },
  })

  const originalDuplicate = cluster.duplicate.bind(cluster)
  cluster.duplicate = (startupNodes, options) => {
    const duplicate = originalDuplicate(
      startupNodes,
      // ioredis 5 replaces `redisOptions` as a whole, which would drop the
      // Connector of the node connections too; ioredis 6 merges them.
      options?.redisOptions
        ? { ...options, redisOptions: { Connector, ...options.redisOptions } }
        : options,
    )
    connectSubscribersInMemory(duplicate, Connector)
    return duplicate
  }
}

/**
 * Run `teardown` once `client` and every `duplicate()` made from it, directly or
 * not, are closed. Until then a closing client only ends its own connections,
 * which ioredis does itself. Both `quit()` and `disconnect()` are wrapped, so
 * the virtual connections and server state are torn down no matter which path
 * the consumer (or ioredis itself) takes.
 */
function closeWithLastClient(
  client: RedisClient | RedisCluster,
  teardown: () => Promise<unknown>,
): void {
  const open = new Set<RedisClient | RedisCluster>()

  const release = async (closed: RedisClient | RedisCluster) => {
    if (open.delete(closed) && open.size === 0) {
      await teardown()
    }
  }

  const track = (tracked: RedisClient | RedisCluster) => {
    open.add(tracked)

    const originalQuit = tracked.quit.bind(tracked)
    const originalDisconnect = tracked.disconnect.bind(tracked)
    const originalConnect = tracked.connect.bind(tracked)
    const originalDuplicate = tracked.duplicate.bind(tracked) as (
      ...args: unknown[]
    ) => RedisClient | RedisCluster

    tracked.quit = (async (...args: unknown[]) => {
      try {
        return await (originalQuit as (...a: unknown[]) => Promise<unknown>)(
          ...args,
        )
      } finally {
        // Also when it rejects: the connection was already gone.
        await release(tracked)
      }
    }) as typeof tracked.quit

    tracked.disconnect = ((...args: unknown[]) => {
      ;(originalDisconnect as (...a: unknown[]) => void)(...args)
      void release(tracked)
    }) as typeof tracked.disconnect

    // A closed client can be connected again.
    tracked.connect = ((...args: unknown[]) => {
      open.add(tracked)
      return (originalConnect as (...a: unknown[]) => Promise<void>)(...args)
    }) as typeof tracked.connect

    tracked.duplicate = ((...args: unknown[]) => {
      const duplicate = originalDuplicate(...args)
      track(duplicate)
      return duplicate
    }) as typeof tracked.duplicate
  }

  track(client)
}

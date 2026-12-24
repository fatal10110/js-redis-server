import {
  createBackend,
  SOCKETLESS_CLUSTER_BASE_PORT,
  type Backend,
} from '../backend'
import type { CompatibilitySpec } from '../core/compatibility'
import {
  createVirtualConnection,
  type VirtualConnection,
} from '../core/transports/virtual-connection'
import type { EnableDebugCommand } from '../state'
import type { MockClock } from '../mock-clock'
import type { SeedEntry } from '../seed'
import type { NodePipeline } from './node-registry'
import type {
  Redis as RedisClient,
  Cluster as RedisCluster,
  RedisOptions,
} from 'ioredis'
import type AbstractConnector from 'ioredis/built/connectors/AbstractConnector'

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
  /** The time the mock goes by, for a test to move; see {@link MockClock}. */
  clock?: MockClock
  /** Pre-populate the keyspace before the client connects. */
  seed?: readonly SeedEntry[]
}

export type CreateIoredisMockStandaloneOptions = IoredisMockServerOptions & {
  cluster?: false
  databaseCount?: number
}

export type CreateIoredisMockClusterOptions = IoredisMockServerOptions & {
  cluster: {
    masters: number
    /** Replicas of each master. Defaults to 0. */
    replicas?: number
    /** The older name of `replicas`, which wins when both are set. */
    replicasPerMaster?: number
  }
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
 * server do; the in-memory server closes with the last of them, and opens again
 * with the first that connects, by `connect()` or as a new `duplicate()`.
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
  const { cluster } = options
  const backend = createBackend({
    cluster: cluster
      ? {
          masters: cluster.masters,
          replicas: cluster.replicas ?? cluster.replicasPerMaster,
          basePort: SOCKETLESS_CLUSTER_BASE_PORT,
        }
      : undefined,
    databaseCount: options.cluster
      ? undefined
      : options.databaseCount || undefined,
    enableDebugCommand: options.enableDebugCommand,
    compatibility: options.compatibility,
    randomSeed: options.randomSeed,
    clock: options.clock?.serverClock,
  })
  if (options.seed) {
    await backend.seed(options.seed)
  }

  const tracker = new VirtualConnectionTracker()
  const Connector = buildConnectorClass(ioredis, backend, tracker)
  const client = cluster
    ? createClusterClient(ioredis, backend, Connector)
    : createStandaloneClient(ioredis, backend, Connector)
  closeWithLastClient(client, {
    drain: () => tracker.closeAll(),
    close: () => backend.close(),
    reopen: () => backend.reopen(),
  })
  return client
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
 * It resolves its own `options.host/port` against the backend and opens a
 * virtual connection to that node's in-memory pipeline. Closing over the
 * backend + tracker means `duplicate()` (same `Connector` reference) reuses the
 * same pipelines — the two clients share one keyspace + pub/sub broker.
 */
function buildConnectorClass(
  ioredis: IoredisModule,
  backend: Backend,
  tracker: VirtualConnectionTracker,
) {
  const [firstNode] = backend.nodes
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
      this.host = opts.host ?? firstNode.host
      this.port = opts.port ?? firstNode.port
    }

    connect(): Promise<AbstractConnector['stream']> {
      this.connecting = true
      const pipeline = backend.resolve(this.host, this.port)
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

function createStandaloneClient(
  ioredis: IoredisModule,
  backend: Backend,
  Connector: InMemoryConnectorClass,
): RedisClient {
  const { host, port } = backend.nodes[0]
  return new ioredis.Redis({
    host,
    port,
    Connector,
    lazyConnect: false,
    // No real socket = no real reconnect; a failed (post-close) connect must
    // not retry forever and keep the process alive.
    retryStrategy: () => null,
    maxRetriesPerRequest: 1,
  })
}

function createClusterClient(
  ioredis: IoredisModule,
  backend: Backend,
  Connector: InMemoryConnectorClass,
): RedisCluster {
  const { host, port } = backend.nodes[0]
  const cluster = new ioredis.Cluster([{ host, port }], {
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
  })
  connectSubscribersInMemory(cluster, Connector)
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

/** The in-memory server, as {@link closeWithLastClient} closes and reopens it. */
type MockServer = {
  /** Ends the connections that are still open. */
  drain(): Promise<void>
  close(): void
  /** Undoes {@link close}; does nothing while the server is open. */
  reopen(): void
}

/**
 * Close `server` once `client` and every `duplicate()` made from it, directly or
 * not, are closed. Until then a closing client only ends its own connections,
 * which ioredis does itself. Both `quit()` and `disconnect()` are wrapped, so
 * the virtual connections and server state are torn down no matter which path
 * the consumer (or ioredis itself) takes. A client that connects again, by the
 * consumer or by ioredis' own reconnect, opens the server again, and so does a
 * `duplicate()` of a closed client.
 */
function closeWithLastClient(
  client: RedisClient | RedisCluster,
  server: MockServer,
): void {
  const open = new Set<RedisClient | RedisCluster>()

  const release = async (closed: RedisClient | RedisCluster) => {
    if (!open.delete(closed) || open.size > 0) {
      return
    }
    await server.drain()
    // A client may have connected again while the old connections ended.
    if (open.size === 0) {
      server.close()
    }
  }

  const track = (tracked: RedisClient | RedisCluster) => {
    open.add(tracked)
    let connects = 0

    const originalQuit = tracked.quit.bind(tracked)
    const originalDisconnect = tracked.disconnect.bind(tracked)
    const originalConnect = tracked.connect.bind(tracked)
    const originalDuplicate = tracked.duplicate.bind(tracked) as (
      ...args: unknown[]
    ) => RedisClient | RedisCluster

    tracked.quit = (async (...args: unknown[]) => {
      const connectsBefore = connects
      try {
        return await (originalQuit as (...a: unknown[]) => Promise<unknown>)(
          ...args,
        )
      } finally {
        // Also when it rejects: the connection was already gone. Not when a
        // connect() overtook it (a cluster client takes one while it quits).
        if (connects === connectsBefore) {
          await release(tracked)
        }
      }
    }) as typeof tracked.quit

    tracked.disconnect = ((...args: unknown[]) => {
      ;(originalDisconnect as (...a: unknown[]) => void)(...args)
      void release(tracked)
    }) as typeof tracked.disconnect

    // A closed client can be connected again. ioredis refuses to while it still
    // counts as connected, as right after a standalone disconnect(); such a
    // client stays released. The status changes before connect() returns.
    tracked.connect = ((...args: unknown[]) => {
      const wasConnecting = tracked.status === 'connecting'
      const connected = (originalConnect as (...a: unknown[]) => Promise<void>)(
        ...args,
      )
      if (!wasConnecting && tracked.status === 'connecting') {
        connects += 1
        open.add(tracked)
        server.reopen()
      }
      return connected
    }) as typeof tracked.connect

    // A connect() that fails leaves nobody to close the client. The event comes
    // a tick after the status, which a connect() may have changed again.
    tracked.on('end', () => {
      if (tracked.status === 'end') {
        void release(tracked)
      }
    })

    tracked.duplicate = ((...args: unknown[]) => {
      const duplicate = originalDuplicate(...args)
      track(duplicate)
      // It connects from its constructor, before its connect() is wrapped; a
      // lazy one calls the wrapped connect() later.
      if (duplicate.status === 'connecting') {
        server.reopen()
      }
      return duplicate
    }) as typeof tracked.duplicate
  }

  track(client)
}

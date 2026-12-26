import { createRedisCommandExecutor } from './commands'
import { resetConfig } from './commands/config'
import {
  buildClusterNodes,
  type ClusterNodePipeline,
  type ClusterNodes,
} from './cluster'
import type { ServerClock } from './core/clock'
import { resolveCompatibilityProfile } from './core/compatibility'
import { DEFAULT_HOST, connectableHost } from './core/network-address'
import { seedCluster, seedStandalone, type SeedEntry } from './seed'
import {
  RedisClusterTopology,
  RedisServerState,
  type RedisServerStateOptions,
  type ReplicationLink,
} from './state'

/** Databases of a standalone server, as in real Redis' redis.conf. */
const DEFAULT_DATABASE_COUNT = 16
/** Port of a standalone server until something listens. */
const DEFAULT_PORT = 6379
/**
 * First port of a cluster nothing listens for. Each node needs a `host:port` of
 * its own: `CLUSTER SLOTS` and `MOVED` name it.
 */
export const SOCKETLESS_CLUSTER_BASE_PORT = 7000

export type BackendOptions = Pick<
  RedisServerStateOptions,
  | 'enableDebugCommand'
  | 'compatibility'
  | 'availabilityZone'
  | 'requirepass'
  | 'luaInstructionLimit'
  | 'randomSeed'
  | 'clock'
> & {
  /**
   * Build a cluster instead of a standalone server. With `basePort` 0 every
   * node has port 0 until its listener is bound.
   */
  cluster?: { masters: number; replicas?: number; basePort: number }
  /** Databases of each node. Defaults to 16 standalone, 1 in a cluster. */
  databaseCount?: number
  /** The host the listeners bind; the nodes announce how to reach it. */
  host?: string
  /** See `RedisClusterOptions.replicaUpdateDelayMs`. */
  replicaUpdateDelayMs?: number
}

/**
 * A server without a transport: a cluster, or a standalone server as its one
 * node. Every factory builds one with {@link createBackend} and puts a front end
 * on it: TCP listeners, a client library's connector, an in-memory session.
 */
export class Backend {
  /** The cluster's topology; it has no nodes on a standalone server. */
  readonly topology: RedisClusterTopology
  readonly nodes: readonly ClusterNodePipeline[]
  private readonly replicationLinks: readonly ReplicationLink[]

  constructor({ topology, nodes, replicationLinks }: ClusterNodes) {
    this.topology = topology
    this.nodes = nodes
    this.replicationLinks = replicationLinks
  }

  /** The node built with this address. */
  resolve(host: string, port: number): ClusterNodePipeline | undefined {
    return this.nodes.find(node => node.host === host && node.port === port)
  }

  /** Preload keys, each on the node that owns its slot. */
  seed(entries: readonly SeedEntry[]): Promise<void> {
    if (this.topology.nodes.length === 0) {
      return seedStandalone(this.nodes[0].state, entries)
    }
    const nodes = this.nodes.map(({ id, state }) => ({ id, server: state }))
    return seedCluster({ topology: this.topology, nodes }, entries)
  }

  /** Clear the data of every node. */
  flush(): Promise<void> {
    return this.inEveryTurn(state => state.flushAllDatabases())
  }

  /** {@link flush}, and put back what a new server starts with. */
  reset(): Promise<void> {
    return this.inEveryTurn(async state => {
      state.flushAllDatabases()
      state.scriptCache.flush()
      // A pause left over would end by the moved clock, maybe hours away.
      state.clientPause.unpause()
      state.clock.reset()
      state.persistence.reset()
      await resetConfig(state)
    })
  }

  /** Moves the clock the nodes share, then expires what is due by it. */
  async moveTime(move: (clock: ServerClock) => void): Promise<void> {
    const { clock } = this.nodes[0].state
    move(clock)
    await clock.sweep()
  }

  /**
   * Stop replication and release every node: timers, Lua engines, sockets that
   * commands opened. The data stays. Safe to call again.
   */
  close(): void {
    for (const link of this.replicationLinks) {
      link.close()
    }
    for (const { state } of this.nodes) {
      state.close()
    }
  }

  /** Undo {@link close}: replicas resync and follow their masters again. */
  reopen(): void {
    for (const { state } of this.nodes) {
      state.reopen()
    }
    for (const link of this.replicationLinks) {
      link.reopen()
    }
  }

  /**
   * Forget what a real server that is shut down and started again has lost: the
   * scripts, and the CONFIG SET parameters and ACL users no file holds. The
   * data and functions it loads from the RDB file it saved on its way down.
   */
  forgetProcessState(): Promise<void> {
    return this.inEveryTurn(async state => {
      state.scriptCache.flush()
      await resetConfig(state)
    })
  }

  private async inEveryTurn(
    work: (state: RedisServerState) => unknown,
  ): Promise<void> {
    await Promise.all(
      this.nodes.map(({ state }) => state.runInTurn(() => work(state))),
    )
  }
}

export function createBackend({
  cluster,
  databaseCount,
  host: bindHost,
  replicaUpdateDelayMs,
  ...settings
}: BackendOptions = {}): Backend {
  const host = connectableHost(bindHost || DEFAULT_HOST)
  if (cluster) {
    return new Backend(
      buildClusterNodes({
        ...settings,
        masters: cluster.masters,
        replicasPerMaster: cluster.replicas ?? 0,
        basePort: cluster.basePort,
        databasesPerNode: databaseCount,
        host,
        replicaUpdateDelayMs,
      }),
    )
  }

  const compatibility = resolveCompatibilityProfile(settings.compatibility)
  const node: ClusterNodePipeline = {
    id: 'standalone',
    role: 'master',
    host,
    port: DEFAULT_PORT,
    state: new RedisServerState({
      ...settings,
      databaseCount: databaseCount ?? DEFAULT_DATABASE_COUNT,
      compatibility,
    }),
    executor: createRedisCommandExecutor({ compatibility }),
  }
  return new Backend({
    topology: node.state.clusterTopology,
    nodes: [node],
    replicationLinks: [],
  })
}

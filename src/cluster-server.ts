import {
  DEFAULT_HOST,
  connectableHost,
  formatHostPort,
} from './core/network-address'
import { Resp2Server } from './core/transports/resp2/server'
import { RedisClusterTopology, RedisServerState } from './state'
import {
  buildClusterNodes,
  type RedisClusterOptions,
  type ReplicationLink,
} from './cluster'

export type RedisClusterNodeHandle = {
  id: string
  role: 'master' | 'replica'
  host: string
  port: number
  /** The node's state: what `RedisServerHandle` and `RedisMock` call `state`. */
  server: RedisServerState
}

/**
 * A cluster of socket-backed nodes: {@link buildClusterNodes} assembles the
 * TCP-free pipelines, this wraps each in a {@link Resp2Server} and owns their
 * listen/close lifecycle. The socket layer of {@link buildClusterNodes} — kept
 * out of `cluster.ts` so the node-assembly there stays free of `net`.
 */
export class RedisCluster {
  readonly topology: RedisClusterTopology
  readonly nodes: readonly RedisClusterNodeHandle[]

  private readonly servers: Resp2Server[]
  private readonly replicationLinks: ReplicationLink[]
  /** The nodes being bound by a {@link listen} in progress, if any. */
  private binding?: Promise<void>

  constructor(
    topology: RedisClusterTopology,
    nodes: readonly RedisClusterNodeHandle[],
    servers: readonly Resp2Server[],
    replicationLinks: readonly ReplicationLink[],
  ) {
    this.topology = topology
    this.nodes = nodes
    this.servers = [...servers]
    this.replicationLinks = [...replicationLinks]
  }

  /** Start every node. After {@link close} it starts them again. */
  async listen(): Promise<void> {
    for (const link of this.replicationLinks) {
      link.reopen()
    }
    this.binding = this.bindNodes().finally(() => {
      this.binding = undefined
    })
    try {
      await this.binding
    } catch (err) {
      await this.close()
      throw err
    }
  }

  private async bindNodes(): Promise<void> {
    for (let index = 0; index < this.servers.length; index++) {
      await this.servers[index].listen(this.nodes[index].port)
    }

    // Backfill actual ports — when basePort is 0 the OS assigns random ports
    // and the handles/topology need to reflect what was actually bound. Both
    // arrays are `readonly` in the array sense only; their elements carry a
    // mutable `port`, so no cast is needed.
    this.servers.forEach((server, index) => {
      const actualPort = server.getPort()
      this.nodes[index].port = actualPort
      this.topology.nodes[index].port = actualPort
    })
  }

  async close(): Promise<void> {
    for (const link of this.replicationLinks) {
      link.close()
    }
    // Nodes bind one after another: closing now would leave the listen in
    // progress to bind the remaining ones afterwards.
    if (this.binding) {
      await this.binding.catch(() => {})
    }
    const results = await Promise.allSettled(
      this.servers.map(server => server.close()),
    )
    for (const result of results) {
      if (result.status === 'rejected') {
        throw result.reason
      }
    }
  }

  getAddresses(): string[] {
    return this.nodes.map(node => formatHostPort(node.host, node.port))
  }
}

/**
 * Builds an **un-started** cluster — call {@link RedisCluster.listen} yourself.
 *
 * Prefer {@link createRedisServer} with the `cluster` option, which builds *and*
 * starts the cluster in one call (and is symmetric with
 * `createRedisMock({ cluster })`). This low-level builder is for callers that
 * need to control when `listen()` runs.
 */
export function createRedisCluster(options: RedisClusterOptions): RedisCluster {
  const host = options.host || DEFAULT_HOST
  const { topology, nodes, replicationLinks } = buildClusterNodes({
    ...options,
    host: connectableHost(host),
  })

  const handles: RedisClusterNodeHandle[] = []
  const servers: Resp2Server[] = []

  for (const node of nodes) {
    const handle: RedisClusterNodeHandle = {
      id: node.id,
      // A replica may become a master (CLUSTER REPLICATE NO ONE).
      get role() {
        return topology.getNode(node.id)?.role ?? node.role
      },
      host: node.host,
      port: node.port,
      server: node.state,
    }
    const server = new Resp2Server({
      server: node.state,
      executor: node.executor,
      logger: options.logger,
      nodeRole: node.role,
      host,
      // As `clusterUpdateMyselfAnnouncedPorts`: redirects follow the node.
      onPortChange: port => {
        handle.port = port
        const announced = topology.getNode(node.id)
        if (announced) {
          announced.port = port
        }
      },
    })

    handles.push(handle)
    servers.push(server)
  }

  return new RedisCluster(topology, handles, servers, replicationLinks)
}

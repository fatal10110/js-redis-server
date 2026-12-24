import { formatHostPort } from './core/network-address'
import { Resp2Server } from './core/transports/resp2/server'
import { RedisClusterTopology, RedisServerState } from './state'
import { createBackend, type Backend } from './backend'
import type { RedisClusterOptions } from './cluster'
import type { Logger } from './logger'

export type RedisClusterNodeHandle = {
  /**
   * The node's id, as `CLUSTER MYID` answers it: 40 hex digits, random unless
   * the `randomSeed` option is set. The CLUSTER subcommands take it.
   */
  id: string
  role: 'master' | 'replica'
  host: string
  port: number
  /** The node's state: what `RedisServerHandle` and `RedisMock` call `state`. */
  server: RedisServerState
}

/** What runs while the listeners of a {@link RedisCluster} do. */
type Restartable = {
  /** Undo {@link close}; does nothing when it was not closed. */
  reopen(): void
  close(): void
  /** Forget what does not outlive a restart of the server process. */
  forgetProcessState(): Promise<void>
}

/**
 * The TCP front end of a cluster {@link Backend}: one {@link Resp2Server} per
 * node, and their listen/close lifecycle. Kept out of `backend.ts`, so that the
 * socketless factories do not load the TCP server.
 */
export class RedisCluster {
  readonly topology: RedisClusterTopology
  readonly nodes: readonly RedisClusterNodeHandle[]

  private readonly servers: Resp2Server[]
  /** The ports of the last start; CONFIG SET port does not change them. */
  private startPorts: readonly number[]
  private readonly restartables: readonly Restartable[]
  /** The {@link listen} or {@link restart} in progress, if any. */
  private binding?: Promise<void>

  constructor(
    topology: RedisClusterTopology,
    nodes: readonly RedisClusterNodeHandle[],
    servers: readonly Resp2Server[],
    restartables: readonly Restartable[],
  ) {
    this.topology = topology
    this.nodes = nodes
    this.startPorts = nodes.map(node => node.port)
    this.servers = [...servers]
    this.restartables = [...restartables]
  }

  /** Start every node. After {@link close} it starts them again. */
  listen(): Promise<void> {
    return this.whileBinding(this.start(this.nodes.map(node => node.port)))
  }

  /**
   * {@link close}, then start every node on the port it started on. As after
   * the restart of a real cluster, the data, functions and slots are kept; the
   * scripts, `CONFIG SET` parameters and `ACL SETUSER` users are not. A close
   * during the restart wins; the restart of a closed cluster starts it.
   */
  restart(): Promise<void> {
    const restart = async () => {
      await this.close()
      for (const restartable of this.restartables) {
        await restartable.forgetProcessState()
      }
      await this.start(this.startPorts)
    }
    return this.whileBinding(restart())
  }

  /** Drop every connection to every node; the nodes go on listening. */
  async disconnectClients(): Promise<void> {
    await Promise.all(this.servers.map(server => server.disconnectClients()))
  }

  private whileBinding(work: Promise<void>): Promise<void> {
    const binding = work.finally(() => {
      if (this.binding === binding) {
        this.binding = undefined
      }
    })
    this.binding = binding
    return binding
  }

  private async start(ports: readonly number[]): Promise<void> {
    for (const restartable of this.restartables) {
      restartable.reopen()
    }
    try {
      await this.bindNodes(ports)
    } catch (err) {
      await this.shutDown()
      throw err
    }
  }

  private async bindNodes(ports: readonly number[]): Promise<void> {
    for (let index = 0; index < this.servers.length; index++) {
      await this.servers[index].listen(ports[index])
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
    this.startPorts = this.nodes.map(node => node.port)
  }

  async close(): Promise<void> {
    // Nodes bind one after another: closing now would leave the listen in
    // progress to bind the remaining ones afterwards.
    if (this.binding) {
      await this.binding.catch(() => {})
    }
    await this.shutDown()
  }

  private async shutDown(): Promise<void> {
    for (const restartable of this.restartables) {
      restartable.close()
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
  const {
    masters,
    replicasPerMaster,
    basePort,
    databasesPerNode,
    logger,
    ...settings
  } = options
  const backend = createBackend({
    ...settings,
    cluster: { masters, replicas: replicasPerMaster, basePort },
    databaseCount: databasesPerNode,
  })
  return serveCluster(backend, { host: options.host, logger })
}

/** The un-started TCP front end of a cluster backend. */
export function serveCluster(
  backend: Backend,
  { host, logger }: { host?: string; logger?: Pick<Logger, 'error'> },
): RedisCluster {
  const { topology, nodes } = backend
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
      logger,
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

  return new RedisCluster(topology, handles, servers, [backend])
}

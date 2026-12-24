import { createRedisCommandExecutor } from './commands'
import { configuredEncodingLimits } from './commands/config'
import { encodingRules } from './commands/encoding-rules'
import { resetRdbFile } from './commands/persistence'
import {
  REDIS_CLUSTER_SLOT_COUNT,
  RedisClusterTopology,
  RedisServerState,
  type EnableDebugCommand,
  type RedisDataValue,
  type RedisClusterNode,
  type RedisClusterNodeRole,
  type RedisFunctionLibrary,
  type RedisMutationEvent,
  type RedisScriptCache,
  type RedisServerStateOptions,
  type ReplicationState,
  type ScriptCacheChange,
  type Unsubscribe,
} from './state'
import { randomHexId } from './state/random-id'
import {
  deserializeValue,
  rdbFormatFor,
  serializeValue,
} from './state/rdb/payload'
import { hasLimitedEncoding, type ReplicaContext } from './state/replica-replay'
import { ServerClock } from './core/clock'
import { RandomSource } from './core/random-source'
import type { CommandExecutor } from './core/command-executor'
import type { Logger } from './logger'
import {
  resolveCompatibilityProfile,
  type CompatibilityProfile,
  type CompatibilitySpec,
} from './core/compatibility'

export type RedisClusterOptions = {
  masters: number
  replicasPerMaster?: number
  basePort: number
  /**
   * Address the nodes announce (`MOVED`, `CLUSTER SLOTS`, ...). A socket-backed
   * cluster also binds it. Defaults to `127.0.0.1`.
   */
  host?: string
  databasesPerNode?: number
  /**
   * How long after a write on a master its replicas apply it, in milliseconds.
   * Defaults to 0: they apply it at once.
   */
  replicaUpdateDelayMs?: number
  enableDebugCommand?: EnableDebugCommand
  compatibility?: CompatibilitySpec
  /** Valkey's `availability-zone` of every node (8.0+ profiles). */
  availabilityZone?: string
  /** Password of every node (Redis' `requirepass`). */
  requirepass?: string
  /** Lua instructions a script may run on any node; defaults to 50,000,000. */
  luaInstructionLimit?: number
  /**
   * Makes the random answers (`SPOP`, `SRANDMEMBER`, `RANDOMKEY`, `HRANDFIELD`,
   * `ZRANDMEMBER`, Lua's `math.random`, ...) repeat: servers with the same seed
   * answer the same commands the same. An integer from 0 to 4294967295. Unset
   * by default: random, and `math.random` as on a real server. Each node has
   * its own sequence of it. The node ids repeat too.
   */
  randomSeed?: number
  logger?: Pick<Logger, 'error'>
}

/**
 * A single cluster node, or a standalone server, assembled without any TCP
 * socket: its synthetic `host:port`, state, and the executor all nodes share.
 */
export type ClusterNodePipeline = {
  id: string
  role: RedisClusterNodeRole
  host: string
  port: number
  state: RedisServerState
  executor: CommandExecutor
}

/**
 * The TCP-free product of {@link buildClusterNodes}: the shared topology, every
 * node pipeline, and the replication links wiring replicas to their masters
 * (a `Backend` closes them, else the caller does).
 */
export type ClusterNodes = {
  topology: RedisClusterTopology
  nodes: readonly ClusterNodePipeline[]
  replicationLinks: readonly ReplicationLink[]
}

/**
 * Assembles cluster node pipelines — topology, per-node state + executor, and
 * the replica→master replication links — **without** binding any TCP socket.
 * The cluster half of `createBackend`, which every factory goes through.
 */
export function buildClusterNodes(
  options: RedisClusterOptions & Pick<RedisServerStateOptions, 'clock'>,
): ClusterNodes {
  validateOptions(options)

  const host = options.host ?? '127.0.0.1'
  const replicas = options.replicasPerMaster ?? 0
  const totalNodes = options.masters * (replicas + 1)
  const profile = resolveCompatibilityProfile(options.compatibility)

  if (options.basePort + totalNodes - 1 > 65535) {
    throw new Error('Cluster base-port range exceeds 65535')
  }

  // A source of its own: the nodes' commands draw from theirs as without it.
  const idSource =
    options.randomSeed === undefined
      ? undefined
      : new RandomSource(options.randomSeed).fork()

  const topologyNodes: RedisClusterNode[] = []
  let portOffset = 0
  // When basePort is 0 the OS assigns each server a random free port. Holding
  // all topology entries at 0 keeps listen() consistent across all nodes;
  // listen() backfills the real bound ports afterwards.
  const allocatePort = () =>
    options.basePort === 0 ? 0 : options.basePort + portOffset++

  for (let i = 0; i < options.masters; i++) {
    topologyNodes.push({
      id: randomHexId(idSource),
      role: 'master',
      host,
      port: allocatePort(),
      slots: [computeSlotRange(i, options.masters)],
    })
  }

  for (let i = 0; i < options.masters; i++) {
    const master = topologyNodes[i]
    for (let r = 0; r < replicas; r++) {
      topologyNodes.push({
        id: randomHexId(idSource),
        role: 'replica',
        host,
        port: allocatePort(),
        masterId: master.id,
        slots: master.slots,
      })
    }
  }

  const topology = new RedisClusterTopology(topologyNodes)

  const replicationLinks: ReplicationLink[] = []
  const nodeStates = createClusterNodeStates(
    topologyNodes,
    topology,
    options.databasesPerNode ?? 1,
    options.replicaUpdateDelayMs ?? 0,
    options.enableDebugCommand,
    profile,
    replicationLinks,
    options,
  )

  // One for every node: it goes by the state a command runs on.
  const executor = createRedisCommandExecutor({ compatibility: profile })
  const nodes = topologyNodes.map<ClusterNodePipeline>(node => {
    const state = nodeStates.get(node.id)
    if (!state) {
      throw new Error(`Missing state for cluster node ${node.id}`)
    }

    return {
      id: node.id,
      role: node.role,
      host: node.host,
      port: node.port,
      state,
      executor,
    }
  })

  return { topology, nodes, replicationLinks }
}

export function computeSlotRange(
  masterIndex: number,
  masters: number,
): [number, number] {
  if (!Number.isInteger(masters) || masters < 1) {
    throw new Error(`Invalid masters count ${masters}`)
  }
  if (
    !Number.isInteger(masterIndex) ||
    masterIndex < 0 ||
    masterIndex >= masters
  ) {
    throw new Error(`Invalid master index ${masterIndex}`)
  }

  // redis-cli's `--cluster create` split (clusterManagerCommandCreate), in
  // its float32 arithmetic: 3 masters get 0-5460, 5461-10922, 10923-16383.
  const slotsPerNode = Math.fround(REDIS_CLUSTER_SLOT_COUNT / masters)
  let cursor = 0
  let first = 0
  for (let index = 0; ; index++) {
    let last = Math.round(Math.fround(Math.fround(cursor + slotsPerNode) - 1))
    if (last > REDIS_CLUSTER_SLOT_COUNT || index === masters - 1) {
      last = REDIS_CLUSTER_SLOT_COUNT - 1
    }
    if (last < first) {
      last = first
    }
    if (index === masterIndex) {
      return [first, last]
    }
    first = last + 1
    cursor = Math.fround(cursor + slotsPerNode)
  }
}

function validateOptions(options: RedisClusterOptions): void {
  if (!Number.isInteger(options.masters) || options.masters < 1) {
    throw new Error(`Invalid masters count ${options.masters}`)
  }
  if (
    options.replicasPerMaster !== undefined &&
    (!Number.isInteger(options.replicasPerMaster) ||
      options.replicasPerMaster < 0)
  ) {
    throw new Error(`Invalid replicasPerMaster ${options.replicasPerMaster}`)
  }
  if (
    !Number.isInteger(options.basePort) ||
    options.basePort < 0 ||
    options.basePort > 65535
  ) {
    throw new Error(`Invalid basePort ${options.basePort}`)
  }
  if (
    options.replicaUpdateDelayMs !== undefined &&
    (!Number.isInteger(options.replicaUpdateDelayMs) ||
      options.replicaUpdateDelayMs < 0)
  ) {
    throw new Error(
      `Invalid replicaUpdateDelayMs ${options.replicaUpdateDelayMs}`,
    )
  }
}

export type ReplicationLink = {
  close(): void
  /** Undo {@link close}: resync the replica, then follow its master again. */
  reopen(): void
  /** Close for good: {@link reopen} does nothing any more. */
  detach(): void
}

function createClusterNodeStates(
  nodes: readonly RedisClusterNode[],
  topology: RedisClusterTopology,
  databaseCount: number,
  replicaUpdateDelayMs: number,
  enableDebugCommand: EnableDebugCommand | undefined,
  profile: CompatibilityProfile,
  replicationLinks: ReplicationLink[],
  {
    availabilityZone,
    requirepass,
    luaInstructionLimit,
    randomSeed,
    clock = new ServerClock(),
  }: Pick<
    RedisServerStateOptions,
    | 'availabilityZone'
    | 'requirepass'
    | 'luaInstructionLimit'
    | 'randomSeed'
    | 'clock'
  >,
): Map<string, RedisServerState> {
  const states = new Map<string, RedisServerState>()
  const followedMasters = new Set<RedisServerState>()

  for (const node of nodes) {
    states.set(
      node.id,
      new RedisServerState({
        databaseCount,
        clusterTopology: topology,
        clusterNodeId: node.id,
        enableDebugCommand,
        compatibility: profile,
        availabilityZone,
        requirepass,
        luaInstructionLimit,
        randomSeed,
        clock,
        activeExpiryIntervalMs: node.role === 'replica' ? false : undefined,
        replica: node.role === 'replica',
      }),
    )
  }

  for (const node of nodes) {
    if (node.role !== 'replica') {
      continue
    }

    const master = node.masterId ? states.get(node.masterId) : undefined
    const replica = states.get(node.id)
    if (!master || !replica) {
      throw new Error(`Replica ${node.id} references missing master state`)
    }

    // Ahead of the first link, so a change is counted before it is sent.
    if (!followedMasters.has(master)) {
      followedMasters.add(master)
      countReplicatedChanges(master)
    }
    const links = createReplicationLinks(master, replica, replicaUpdateDelayMs)
    replicationLinks.push(...links)
    // For CLUSTER REPLICATE NO ONE.
    replica.following = {
      stop: () => links.forEach(link => link.detach()),
      countOwnChanges: () => countReplicatedChanges(replica),
    }
  }

  RedisServerState.connectClusterNodes(states)
  return states
}

/** Moves a master's replication offset with each change its replicas get. */
function countReplicatedChanges(master: RedisServerState): void {
  const { replication } = master
  const count = () => replication.moveTo(replication.offset + 1)
  for (const database of master.databases) {
    database.subscribe(event => {
      if (isPropagated(event)) count()
    })
  }
  master.functionRegistry.subscribe(count)
  if (!master.profile.has('script.load-stays-on-node')) {
    master.scriptCache.subscribe(count)
  }
}

/** Whether real Redis sends its replicas a command for `event`. */
function isPropagated(event: RedisMutationEvent): boolean {
  return (
    !event.unpropagated &&
    event.type !== 'notify' &&
    event.type !== 'new' &&
    event.type !== 'keymiss' &&
    event.type !== 'signal'
  )
}

function createReplicationLinks(
  master: RedisServerState,
  replica: RedisServerState,
  delayMs: number,
): ReplicationLink[] {
  const functions = master.functionRegistry
  const offsets = { master: master.replication, replica: replica.replication }
  const context: ReplicaContext = {
    databases: replica.databases,
    encodingRules: () => encodingRules(replica),
  }
  return [
    ...master.databases.map((masterDb, index) => {
      const replicaDb = replica.getDatabase(index)
      return new StateReplicationLink<RedisMutationEvent>(
        () => syncDatabase(master, replica, index),
        listener => masterDb.subscribe(listener),
        event => {
          replicaDb.applyReplicated(event, context)
          if (event.type === 'flush' && event.endsFlushall) {
            resetRdbFile(replica)
          }
        },
        delayMs,
        offsets,
      )
    }),
    // FUNCTION LOAD / DELETE / RESTORE / FLUSH replicate like any write.
    new StateReplicationLink<{ libraries: RedisFunctionLibrary[] }>(
      () => replica.functionRegistry.replaceAll(functions.list()),
      listener =>
        functions.subscribe(() => listener({ libraries: functions.list() })),
      ({ libraries }) => replica.functionRegistry.replaceAll(libraries),
      delayMs,
      offsets,
    ),
    ...(master.profile.has('script.load-stays-on-node')
      ? []
      : [
          createScriptLink(
            master.scriptCache,
            replica.scriptCache,
            delayMs,
            offsets,
          ),
        ]),
  ]
}

/**
 * Redis 6.2: SCRIPT LOAD and SCRIPT FLUSH replicate (an EVAL's script does
 * not), and a resync brings every script of the master, next to those the
 * replica has (redis@6.2.14 rdb.c:1304, 2543).
 */
function createScriptLink(
  master: RedisScriptCache,
  replica: RedisScriptCache,
  delayMs: number,
  offsets: ReplicationOffsets,
): ReplicationLink {
  return new StateReplicationLink<ScriptCacheChange>(
    () => master.list().forEach(script => replica.load(script)),
    listener => master.subscribe(listener),
    change => {
      if (change.type === 'load') replica.load(change.script)
      else replica.flush()
    },
    delayMs,
    offsets,
  )
}

/**
 * A full resync of database `index`; like the RDB load of real Redis, it
 * publishes no event, and gives each value the encoding it has once loaded
 * under the replica's own limits.
 */
function syncDatabase(
  master: RedisServerState,
  replica: RedisServerState,
  index: number,
): void {
  const replicaDb = replica.getDatabase(index)
  replicaDb.flush()
  for (const entry of master.getDatabase(index).resyncSnapshot()) {
    replicaDb.set(entry.key, loadedValue(entry.value, master, replica), {
      expiresAt: entry.expiresAt,
      announceNew: false,
    })
  }
}

function loadedValue(
  value: RedisDataValue,
  master: RedisServerState,
  replica: RedisServerState,
): RedisDataValue {
  if (!hasLimitedEncoding(value.type)) return value
  const format = rdbFormatFor(master.profile)
  const saved = serializeValue(
    value,
    format,
    master.clock.now(),
    configuredEncodingLimits(master),
  )
  return deserializeValue(saved, format, configuredEncodingLimits(replica))
}

type ReplicationOffsets = {
  readonly master: ReplicationState
  readonly replica: ReplicationState
}

/** Applies every change of a master's state to a replica, `delayMs` later. */
class StateReplicationLink<TEvent extends object> implements ReplicationLink {
  private unsubscribe?: Unsubscribe
  private readonly timers = new Set<ReturnType<typeof setTimeout>>()
  private detached = false

  constructor(
    private readonly sync: () => void,
    private readonly subscribe: (
      listener: (event: TEvent) => void,
    ) => Unsubscribe,
    private readonly apply: (event: TEvent) => void,
    private readonly delayMs: number,
    private readonly offsets: ReplicationOffsets,
  ) {
    this.reopen()
  }

  reopen(): void {
    if (this.unsubscribe || this.detached) {
      return
    }
    this.sync()
    this.offsets.replica.moveTo(this.offsets.master.offset)
    this.unsubscribe = this.subscribe(event => this.replicate(event))
  }

  detach(): void {
    this.detached = true
    this.close()
  }

  close(): void {
    this.unsubscribe?.()
    this.unsubscribe = undefined
    for (const timer of this.timers) {
      clearTimeout(timer)
    }
    this.timers.clear()
  }

  private replicate(event: TEvent): void {
    const { master, replica } = this.offsets
    const { offset } = master
    if (this.delayMs === 0) {
      this.apply(event)
      replica.moveTo(offset)
      return
    }

    // A write's (or propagate's) value is cloned on first read; read it now,
    // so the replica later applies this write's value rather than the key's
    // state by then.
    const snapshot = { ...event }
    const timer = setTimeout(() => {
      this.timers.delete(timer)
      this.apply(snapshot)
      replica.moveTo(offset)
    }, this.delayMs)
    this.timers.add(timer)
  }
}

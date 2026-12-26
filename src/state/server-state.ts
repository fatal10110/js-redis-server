import {
  keyHashSlot,
  REDIS_CLUSTER_SLOT_COUNT,
  RedisClusterTopology,
  type RedisClusterNode,
  type RedisClusterNodeRole,
} from './cluster-topology'
import { AclLog } from './acl-log'
import { AclUsers, type AclUser } from './acl-users'
import { RedisDatabase } from './database'
import { KeyspaceNotifier, type KeyspaceNotifyFlags } from './keyspace-notifier'
import { RedisMonitorFeed } from './monitor-feed'
import { invalidationPoint, type Unsubscribe } from './mutation-events'
import { signalOrders } from './signal-order'
import { RedisPubSubBroker } from './pubsub-broker'
import { RedisScriptCache } from './script-cache'
import { RedisFunctionRegistry } from './function-registry'
import { ServerClock } from '../core/clock'
import type { Int64 } from '../core/int64'
import { RandomSource } from '../core/random-source'
import { errors } from '../core/redis-error'
import { SerialTurnQueue } from '../core/turn-queue'
import { ClientPauseState } from './client-pause'
import { PersistenceState } from './persistence-state'
import { ReplicationState } from './replication-state'
import { ClusterSlotStats } from './cluster-slot-stats'
import { SlotMigrations } from './slot-migrations'
import { ServerStats } from './server-stats'
import { ClientTrackingTable } from './client-tracking'
import type { RedisClientSession } from '../core/redis-context'
import type { ReadyKeys } from '../commands/blocking'
import type { MigrateSocketCache } from '../commands/migrate-socket'
import {
  assertLuaInstructionLimit,
  createRedisLuaRuntime,
  type LuaRuntimeKind,
  type RedisLuaRuntime,
} from '../core/lua-runtime'
import type { LuaRandomSequence } from '../core/lua-random-state'
import {
  resolveCompatibilityProfile,
  type CompatibilityProfile,
  type CompatibilitySpec,
} from '../core/compatibility'

/** A runtime, once it is created, and the call that creates it. */
type LuaRuntimeSlot = {
  promise: Promise<RedisLuaRuntime> | null
  runtime: RedisLuaRuntime | null
}

export type RedisServerStateOptions = {
  databaseCount?: number
  /** The cluster this server is a node of; it needs `clusterNodeId`. */
  clusterTopology?: RedisClusterTopology
  /** Which node of `clusterTopology` this server is. */
  clusterNodeId?: string
  /**
   * Interval for the background active-expiry sweep. Set to `false` to disable
   * the timer for tests that need full manual control of expiration.
   */
  activeExpiryIntervalMs?: number | false
  /** A cluster replica: its keys expire when its master deletes them. */
  replica?: boolean
  /**
   * Optional server password (Redis `requirepass`). When set, connections start
   * unauthenticated and must `AUTH` before running most commands. When unset,
   * the default user is `nopass` and no authentication is enforced. CONFIG SET
   * changes it later.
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
  /** See {@link EnableDebugCommand}. Defaults to `no`, like the real server. */
  enableDebugCommand?: EnableDebugCommand
  /**
   * Valkey's `--availability-zone`: the zone CONFIG GET and HELLO report.
   * Unset by default; an error on a profile without the parameter.
   */
  availabilityZone?: string
  compatibility?: CompatibilitySpec
  /** The time the server goes by; the nodes of a cluster share one. */
  clock?: ServerClock
}

/**
 * Redis `enable-debug-command`, set at startup: whether clients may run DEBUG.
 * `local` allows those connected over loopback. Redis 6.2 has no such option
 * and always allows it.
 */
export type EnableDebugCommand = 'no' | 'local' | 'yes'

/** A replica of a cluster master, and its own state. */
export type ServerReplica = { node: RedisClusterNode; state: RedisServerState }

/** The link of a cluster node to the master it follows, if it does. */
export interface ReplicationLink {
  /**
   * Apply every change of `master` from now on, in place of the one followed
   * so far. `resumed`: it has the data of `master` already, so copies nothing.
   */
  follow(master: RedisServerState, resumed: boolean): void
  /** Apply the changes that are on their way (`replicaUpdateDelayMs`) now. */
  catchUp(): void
  /** Follow no master any more; changes on their way are lost. */
  stop(): void
  /** Pause: the node closes. */
  close(): void
  /** Undo {@link close}: copy the master's data, then follow it again. */
  reopen(): void
}

/** CLUSTER INFO's `cluster_state` and `cluster_size`. */
type ClusterState = {
  ok: boolean
  /** The masters that have a slot. */
  size: number
}

/** The TCP listener of a server, as CONFIG SET port moves it. */
export interface ServerListener {
  /** The port it was started on. */
  readonly startPort: number
  /**
   * Listen on `port` instead (0: on none), keeping the open connections.
   * Rejects, and stays where it is, when it cannot.
   */
  move(port: number): Promise<void>
}

const DEFAULT_ACTIVE_EXPIRY_INTERVAL_MS = 100

/** Redis' compiled-in default for `proto-max-bulk-len`: 512MB. */
const DEFAULT_PROTO_MAX_BULK_LEN = 536870912n

/** Redis' compiled-in defaults for `maxclients` and `port`. */
const DEFAULT_MAX_CLIENTS = 10000
const DEFAULT_PORT = 6379

/** Redis' compiled-in defaults for the `min-replicas` parameters. */
const DEFAULT_MIN_REPLICAS_TO_WRITE = 0
const DEFAULT_MIN_REPLICAS_MAX_LAG = 10

export class RedisServerState {
  readonly databases: RedisDatabase[]
  readonly scriptCache = new RedisScriptCache()
  readonly monitorFeed = new RedisMonitorFeed()
  readonly pubsubBroker: RedisPubSubBroker
  readonly functionRegistry = new RedisFunctionRegistry()
  readonly clusterTopology: RedisClusterTopology
  readonly enableDebugCommand: EnableDebugCommand
  readonly profile: CompatibilityProfile
  /** The time of every deadline, idle time and timestamp of this server. */
  readonly clock: ServerClock
  /** When this server started, by its {@link clock}. */
  readonly startTime: number
  /** What the random answers are drawn from, except `math.random`'s. */
  readonly random: RandomSource
  /**
   * The server's single serialization turn. Every command on every database —
   * plus active expiry and seeding — runs under a turn from this queue, so the
   * mock is single-threaded across all databases exactly like real Redis. A
   * blocking command yields the turn while parked (`RedisTurnHandle.suspend`).
   * Each cluster node has its own `RedisServerState`, hence its own queue.
   */
  readonly turnQueue = new SerialTurnQueue()
  private readonly closeHooks = new Set<() => void>()
  /**
   * CLIENT PAUSE: server-wide, like real Redis. The client-pause execution
   * policy postpones commands while it is active.
   */
  readonly clientPause: ClientPauseState
  /** SAVE, BGSAVE, BGREWRITEAOF, LASTSAVE and the file of DEBUG RELOAD. */
  readonly persistence: PersistenceState
  /** The replication id and offset ROLE, INFO and WAIT go by. */
  readonly replication = new ReplicationState()
  /** What CLUSTER SLOT-STATS reports of each slot beyond its keys. */
  readonly slotStats = new ClusterSlotStats()
  /**
   * CONFIG `cluster-require-full-coverage`: one slot without an owner takes
   * the whole cluster down.
   */
  requireFullCoverage = true
  private keptClusterState?: ClusterState
  /** CLUSTER MIGRATESLOTS: the slots that moved from or to this node. */
  readonly slotMigrations: SlotMigrations
  /** What INFO counts, until CONFIG RESETSTAT. */
  readonly stats: ServerStats
  /** Set on every cluster node, by whoever built the cluster. */
  replicationLink?: ReplicationLink
  /** CLIENT TRACKING: the keys tracking clients read, and their modes. */
  readonly clientTracking = new ClientTrackingTable(() =>
    this.getConnectedClients(),
  )
  /**
   * Parsed `notify-keyspace-events` flags; empty disables keyspace
   * notifications. Parsed once by CONFIG SET (and rendered back to Redis'
   * canonical string by CONFIG GET), so the wired {@link KeyspaceNotifier}
   * reads it on each mutation without re-parsing.
   */
  notifyKeyspaceEvents: KeyspaceNotifyFlags = new Set()
  /**
   * Redis `proto-max-bulk-len` (default 512MB), as a bigint so the full
   * configurable range (up to int64 max) round-trips exactly. It caps how large
   * a single string value may grow: APPEND and SETRANGE refuse rather than
   * allocate past it. Managed via CONFIG GET/SET.
   */
  protoMaxBulkLen = DEFAULT_PROTO_MAX_BULK_LEN
  /**
   * Redis `maxclients`, managed via CONFIG GET/SET: a TCP connection past it is
   * refused as it is accepted, those already open stay.
   */
  maxClients = DEFAULT_MAX_CLIENTS
  /**
   * Redis `min-replicas-to-write` and `min-replicas-max-lag`, managed via
   * CONFIG GET/SET: see {@link hasEnoughGoodReplicas}.
   */
  minReplicasToWrite = DEFAULT_MIN_REPLICAS_TO_WRITE
  minReplicasMaxLag = DEFAULT_MIN_REPLICAS_MAX_LAG
  /**
   * Valkey's `import-mode`, managed via CONFIG GET/SET: this server expires
   * nothing by itself ({@link RedisDatabase}), and commands store what they
   * give a deadline already past ({@link deletesAtDeadline}).
   */
  importMode = false
  /** INFO's `rejected_connections`: those refused over {@link maxClients}. */
  rejectedConnections = 0
  /**
   * Where the TCP listener is bound; unset on a server without one (the
   * in-memory client, the client mocks).
   */
  listenAddress?: { readonly host: string; readonly port: number }
  /** Set while that listener runs. */
  listener?: ServerListener
  /** The users, their passwords and what each may run (`ACL SETUSER`). */
  readonly acl: AclUsers
  /** What ACL rules refused, and failed logins (`ACL LOG`). */
  readonly aclLog: AclLog
  private requirepassValue: Buffer
  private readonly startPassword: Buffer
  private readonly luaInstructionLimit?: number
  private readonly randomSeed?: number
  /** Valkey's `availability-zone`, managed via CONFIG GET/SET. */
  availabilityZone: string
  private readonly startAvailabilityZone: string
  /**
   * The values CONFIG SET stored, by parameter name, of the parameters without
   * a field of their own here; one that is missing has its default.
   */
  readonly configValues = new Map<string, string>()
  /**
   * PFDEBUG SIMD ON | OFF. The mock has nothing to switch: only the replies of
   * PFDEBUG SIMD tell.
   */
  hllSimd = true
  /** MIGRATE's cached target connections, from the first one until {@link close}. */
  migrateSockets?: MigrateSocketCache
  /** What blocked clients are served from, from the first one that blocks. */
  readyKeys?: ReadyKeys
  private readonly objectAddresses = new WeakMap<object, string>()
  private nextObjectAddress = 0x7f0000000000
  /** This server's node id in {@link clusterTopology}; none on a standalone one. */
  private readonly clusterNodeId?: string
  /** The state of every node of this server's cluster, by node id. */
  private clusterNodeStates: ReadonlyMap<string, RedisServerState> = new Map()
  /** The other nodes of this server's cluster; none on a standalone server. */
  private clusterPeers: readonly RedisServerState[] = []
  /** The peers of this node's shard: its master and that master's replicas. */
  private shardPeers: readonly RedisServerState[] = []
  private readonly clientSessions = new Set<RedisClientSession>()
  private lastClientId = 0
  private nextVectorSetUid = 0
  private activeExpiryTimer: ReturnType<typeof setTimeout> | null = null
  private closed = false
  private stopSweeping: (() => void) | undefined
  private activeExpiryIntervalMs: number | false | undefined
  private readonly luaRuntimes: Record<LuaRuntimeKind, LuaRuntimeSlot> = {
    scripts: { promise: null, runtime: null },
    functions: { promise: null, runtime: null },
  }
  private readonly luaRandomSequence: LuaRandomSequence = {}

  constructor(options?: RedisServerStateOptions) {
    this.clock = options?.clock ?? new ServerClock()
    this.startTime = this.clock.now()
    this.randomSeed = options?.randomSeed
    this.random = new RandomSource(this.randomSeed)
    this.clientPause = new ClientPauseState(this.clock)
    this.persistence = new PersistenceState(this.clock)
    this.slotMigrations = new SlotMigrations(this.clock)
    this.startPassword = Buffer.from(options?.requirepass ?? '')
    this.requirepassValue = this.startPassword
    this.luaInstructionLimit = options?.luaInstructionLimit
    if (this.luaInstructionLimit !== undefined) {
      assertLuaInstructionLimit(this.luaInstructionLimit)
    }
    this.enableDebugCommand = options?.enableDebugCommand ?? 'no'
    this.profile = resolveCompatibilityProfile(options?.compatibility)
    this.acl = new AclUsers(this.profile, this.startPassword)
    this.aclLog = new AclLog(this.profile)
    this.stats = new ServerStats(this.profile)
    this.startAvailabilityZone = options?.availabilityZone ?? ''
    this.availabilityZone = this.startAvailabilityZone
    if (
      this.availabilityZone !== '' &&
      !this.profile.has('config.availability-zone')
    ) {
      throw new Error(
        `${this.profile.flavor} ${this.profile.version} has no availability-zone (Valkey 8.0+)`,
      )
    }
    const databaseCount = options?.databaseCount ?? 1
    if (!Number.isInteger(databaseCount) || databaseCount < 1) {
      throw new Error(`Invalid database count ${databaseCount}`)
    }

    this.databases = Array.from(
      { length: databaseCount },
      (_, index) =>
        new RedisDatabase(index, {
          clock: this.clock,
          replica: options?.replica,
          isImporting: () => this.importMode,
          expiresFieldsAtOnce: this.profile.has('hash.expired-fields-one-hdel'),
          embedsKeys: this.profile.has('object.embedded-key'),
          signalOrders: signalOrders(this.profile),
          random: this.random.fork(),
        }),
    )
    this.pubsubBroker = new RedisPubSubBroker(this.profile)
    this.clusterTopology =
      options?.clusterTopology ?? new RedisClusterTopology()
    this.clusterNodeId = options?.clusterNodeId
    if (this.clusterEnabled && this.clusterNodeId === undefined) {
      throw new Error('clusterTopology needs the clusterNodeId of this server')
    }
    if (this.clusterNodeId !== undefined && !this.clusterNode) {
      throw new Error(
        `clusterNodeId ${this.clusterNodeId} is not in clusterTopology`,
      )
    }

    // Bridge every database's mutation bus to the Pub/Sub broker so key
    // mutations surface as Redis keyspace/keyevent notifications. The bridge is
    // always wired; it is a cheap no-op while `notifyKeyspaceEvents` is empty.
    const notifier = new KeyspaceNotifier(this.pubsubBroker)
    // Client-side caching invalidations (CLIENT TRACKING) follow the same
    // modified-key signals, each before or after the event's notification.
    for (const database of this.databases) {
      database.subscribe(event => {
        const invalidation = invalidationPoint(event)
        if (invalidation === 'before') this.clientTracking.handle(event)
        notifier.handle(event, this.notifyKeyspaceEvents)
        if (invalidation === 'after') this.clientTracking.handle(event)
      })
    }
    for (const database of this.databases) {
      database.subscribe(event => {
        if (event.type === 'evict') this.stats.expiredKeys++
        // Of any database: the slots may have had keys in it.
        if (event.type === 'flush') {
          this.slotMigrations.finishAll('failed', 'Data was flushed')
        }
      })
    }

    this.activeExpiryIntervalMs = options?.activeExpiryIntervalMs
    this.startActiveExpiry(this.activeExpiryIntervalMs)
    this.sweepWithClock()
  }

  /**
   * Redis' `server.cluster_enabled`: true on a cluster node, false on a
   * standalone server, whose topology has no nodes. Commands that behave
   * differently in cluster mode — `HELLO`/`INFO`'s mode, SORT's BY/GET
   * pattern guard — branch on this rather than on the topology directly.
   */
  get clusterEnabled(): boolean {
    return this.clusterTopology.nodes.length > 0
  }

  /**
   * Redis' `server.port`: the bound port (0 once CONFIG SET port closed it), or
   * the default without a listener.
   */
  get port(): number {
    return this.listenAddress?.port ?? DEFAULT_PORT
  }

  /**
   * Join the nodes of a cluster, by node id, so {@link publish} reaches all of
   * them and {@link spublish} those of the shard, and each node can report the
   * replication of its shard.
   */
  static connectClusterNodes(
    nodes: ReadonlyMap<string, RedisServerState>,
  ): void {
    for (const node of nodes.values()) {
      node.clusterNodeStates = nodes
      node.clusterPeers = [...nodes.values()].filter(peer => peer !== node)
    }
    for (const node of nodes.values()) {
      node.findShardPeers()
    }
  }

  private findShardPeers(): void {
    const { clusterNodeId: id, clusterTopology: topology } = this
    this.shardPeers =
      id === undefined
        ? []
        : topology.shardNodes(id).flatMap(node => {
            const state = this.clusterNodeState(node.id)
            return state && state !== this ? [state] : []
          })
  }

  /** The shards have changed: every node looks for its peers again. */
  private regroupShards(): void {
    for (const state of this.clusterNodeStates.values()) state.findShardPeers()
  }

  /** The master a cluster replica follows; undefined on any other server. */
  get master(): RedisServerState | undefined {
    const masterId = this.clusterNode?.masterId
    return masterId === undefined ? undefined : this.clusterNodeState(masterId)
  }

  /**
   * CLUSTER REPLICATE NO ONE on a cluster replica: it stops following its
   * master and starts over as a master without slots, keys or functions
   * (`clusterSetNodeAsPrimary`, `flushAllDataAndResetRDB`,
   * valkey@9.0.0 cluster_legacy.c:7706). No-op on any other server. The RDB
   * file is left to the caller.
   *
   * @returns whether it was a replica.
   */
  becomeEmptyMaster(): boolean {
    const node = this.clusterNode
    if (node?.role !== 'replica') {
      return false
    }

    this.replicationLink?.stop()
    // Still a replica, so its replication offset stays where it is.
    this.flushAllDatabases()
    this.functionRegistry.replaceAll([])
    this.clusterTopology.promoteReplica(node.id)
    this.regroupShards()
    this.startAsMaster()
    return true
  }

  /**
   * A cluster replica takes the place of its master, with its slots and the
   * data it has (`clusterFailoverReplaceYourMaster`). The former master and its
   * other replicas are left to the caller: see {@link follow}.
   */
  takeOver(): void {
    const node = this.clusterNode
    if (node?.role !== 'replica') return
    this.replicationLink?.stop()
    this.clusterTopology.takeOver(node.id)
    this.regroupShards()
    this.startAsMaster()
  }

  /** From here on it has a history of its own, and expires its own keys. */
  private startAsMaster(): void {
    this.replication.startOwnHistory()
    for (const database of this.databases) database.becomeMaster()
    this.activeExpiryIntervalMs = undefined
    if (!this.closed) this.startActiveExpiry(this.activeExpiryIntervalMs)
  }

  /**
   * A cluster node, a replica or a master without slots, becomes a replica of
   * `master` (`clusterSetMaster`). It gets a copy of the data, unless it can go
   * on from where it is, and so do the replicas it has itself.
   */
  follow(master: RedisServerState): void {
    if (this.clusterNodeId === undefined || !master.clusterNodeId) return
    const resumed = this.replication.canResumeFrom(master.replication)
    this.replicationLink?.stop()
    this.clusterTopology.follow(this.clusterNodeId, master.clusterNodeId)
    this.regroupShards()

    for (const database of this.databases) database.becomeReplica()
    this.activeExpiryIntervalMs = false
    this.stopActiveExpiry()
    this.replication.join(master.replication, resumed)
    // One flush signal for the whole server, as in FLUSHALL.
    this.clientTracking.coalesceFlush(undefined, false, () => {
      this.replicationLink?.follow(master, resumed)
    })
    if (!resumed) {
      for (const { state } of this.replicas) state.follow(this)
    }
  }

  /** This server in its cluster's topology; undefined on a standalone one. */
  get clusterNode(): RedisClusterNode | undefined {
    return this.clusterNodeId === undefined
      ? undefined
      : this.clusterTopology.getNode(this.clusterNodeId)
  }

  /**
   * This server's role in its cluster, read live: CLUSTER FAILOVER and
   * REPLICATE change it. A standalone server is a master.
   */
  get nodeRole(): RedisClusterNodeRole {
    return this.clusterNode?.role ?? 'master'
  }

  /** What this node takes the state of its cluster to be. */
  get clusterState(): ClusterState {
    return this.keptClusterState ?? this.currentClusterState()
  }

  /**
   * Slots are about to be assigned or unassigned. This node works its state
   * out again only before it next sleeps (CLUSTER_TODO_UPDATE_STATE), so for
   * the rest of the command, or of the EXEC or script it is in, it stays.
   */
  keepClusterState(): void {
    if (this.keptClusterState) return
    this.keptClusterState = this.currentClusterState()
    void this.runInTurn(() => {
      this.keptClusterState = undefined
    })
  }

  /**
   * `clusterUpdateState`, redis@7.0.15 cluster.c:4429. No node ever fails, but
   * without a master that has a slot there is no majority either.
   */
  private currentClusterState(): ClusterState {
    const { nodes, assignedSlotCount } = this.clusterTopology
    const size = nodes.filter(
      ({ role, slots }) => role === 'master' && slots.length > 0,
    ).length
    const covered =
      !this.requireFullCoverage ||
      assignedSlotCount === REDIS_CLUSTER_SLOT_COUNT
    return { ok: size > 0 && covered, size }
  }

  /** The state of a node of this server's cluster. */
  clusterNodeState(nodeId: string): RedisServerState | undefined {
    return this.clusterNodeStates.get(nodeId)
  }

  /** The replicas of a cluster master; none on any other server. */
  get replicas(): ServerReplica[] {
    const master = this.clusterNode
    if (!master) return []
    return this.clusterTopology.nodes.flatMap(node => {
      if (node.role !== 'replica' || node.masterId !== master.id) return []
      const state = this.clusterNodeState(node.id)
      return state ? [{ node, state }] : []
    })
  }

  /** Whether `min-replicas-to-write` has an effect: neither setting is 0. */
  get checksGoodReplicas(): boolean {
    return this.minReplicasToWrite !== 0 && this.minReplicasMaxLag !== 0
  }

  /**
   * `checkGoodReplicasStatus` (redis@7.2.4:src/replication.c:3451): whether
   * writes may run. Every replica is a good one, as each is online and
   * acknowledges without lag. A replica takes no writes for its own reason.
   */
  hasEnoughGoodReplicas(): boolean {
    return (
      !this.checksGoodReplicas ||
      this.clusterNode?.role === 'replica' ||
      this.replicas.length >= this.minReplicasToWrite
    )
  }

  /**
   * PUBLISH: deliver to this server's subscribers and, on a cluster node, to
   * those of every other node. Returns the receivers of this server only, as
   * real Redis replies (`pubsubPublishMessageAndPropagateToCluster`,
   * redis@7.4.4:src/pubsub.c:588-608). Keyspace notifications stay on their
   * node: they go to {@link pubsubBroker} instead.
   */
  publish(channel: Buffer, message: Buffer): number {
    const receivers = this.pubsubBroker.publish(channel, message)
    for (const peer of this.clusterPeers) {
      void peer.runInTurn(() => peer.pubsubBroker.publish(channel, message))
    }
    return receivers
  }

  /**
   * SPUBLISH: like {@link publish}, to the nodes of this node's shard only
   * (`clusterPropagatePublish`, redis@7.2.4:src/cluster.c:3865-3888).
   */
  spublish(channel: Buffer, message: Buffer): number {
    const receivers = this.pubsubBroker.spublish(channel, message)
    for (const peer of this.shardPeers) {
      void peer.runInTurn(() => peer.pubsubBroker.spublish(channel, message))
    }
    return receivers
  }

  /**
   * The slot was assigned to another node: its shard subscribers here are
   * unsubscribed, and told so (`removeChannelsInSlot`, redis@7.0.15
   * cluster.c:5911, valkey@9.0.0 pubsub.c:369). The servers send a client's
   * channels in no fixed order.
   */
  dropShardSubscribers(slot: number): void {
    for (const session of this.clientSessions) {
      const channels = session
        .pubsubTargets('shard')
        .filter(channel => keyHashSlot(channel) === slot)
      if (channels.length === 0) {
        continue
      }
      for (const frame of session.pubsubUnsubscribe('shard', channels)) {
        session.sendPush(frame)
      }
    }
  }

  /**
   * Run `work` under this server's turn, so it never interleaves with a
   * command: a message off the cluster bus, seeding, a flush from the mock.
   * The turn is kept until a promise it returns settles.
   */
  async runInTurn(work: () => unknown): Promise<void> {
    const turn = await this.turnQueue.waitTurn()
    try {
      await work()
    } finally {
      turn.release()
    }
  }

  /**
   * Returns this server's own Lua runtime, created lazily and memoized per
   * RedisServerState instance. Scoping the runtime here (rather than a
   * process-wide singleton) keeps each logical node's LuaEngine + script
   * re-entrancy guard isolated, so concurrent EVALs on independent
   * server/cluster nodes never collide (issue #130).
   *
   * Functions run in a runtime of their own, as in Redis: their `redis` table
   * has fewer members (#943). `math.random` goes on from one to the other.
   *
   * A runtime whose engine faulted is dropped and the next call creates a
   * fresh one, as is a creation that failed (#539). Only the engine is
   * replaced: the script cache and the function libraries live here.
   */
  getLuaRuntime(kind: LuaRuntimeKind = 'scripts'): Promise<RedisLuaRuntime> {
    const slot = this.luaRuntimes[kind]
    if (slot.runtime && !slot.runtime.usable) {
      slot.runtime.dispose()
      slot.runtime = null
      slot.promise = null
    }
    if (slot.promise) {
      return slot.promise
    }

    const created: Promise<RedisLuaRuntime> = createRedisLuaRuntime(
      this.profile,
      this.luaInstructionLimit,
      this.randomSeed,
      kind,
      this.luaRandomSequence,
    ).then(
      runtime => {
        if (slot.promise === created) {
          slot.runtime = runtime
        }
        return runtime
      },
      (err: unknown) => {
        if (slot.promise === created) {
          slot.promise = null
        }
        throw err
      },
    )
    slot.promise = created
    return created
  }

  /**
   * Redis' `requirepass`, as the bytes CONFIG GET and SET carry; empty when
   * there is none. Setting it sets the default user's password, but AUTH
   * checks the user ({@link acl}), which ACL SETUSER changes without this.
   */
  get defaultUserPassword(): Buffer {
    return this.requirepassValue
  }

  set defaultUserPassword(password: Buffer) {
    this.requirepassValue = password
    this.acl.setDefaultPassword(password)
  }

  /** The text of {@link defaultUserPassword}; undefined when there is none. */
  get requirepass(): string | undefined {
    return this.requirepassValue.toString() || undefined
  }

  getDatabase(id: number): RedisDatabase {
    const database = this.databases[id]
    if (!database) {
      throw new Error(`Database ${id} does not exist`)
    }

    return database
  }

  /** The `vset-uid` of a vector set made now (`VectorSetTypeNextId`). */
  allocateVectorSetUid(): number {
    return this.nextVectorSetUid++
  }

  /** The CLIENT ID of a client that connects now (`server.next_client_id`). */
  allocateClientId(): number {
    this.lastClientId++
    return this.lastClientId
  }

  registerClientSession(session: RedisClientSession): Unsubscribe {
    this.clientSessions.add(session)
    this.stats.connectionsReceived++
    return () => {
      this.clientSessions.delete(session)
      this.clientTracking.forget(session)
    }
  }

  getConnectedClients(): readonly RedisClientSession[] {
    return [...this.clientSessions]
  }

  /**
   * Remove users, and log out the connections that were logged in as one
   * (`ACLFreeUserAndKillClients`), for the caller to close. Unknown names are
   * skipped.
   */
  removeAclUsers(names: readonly string[]): {
    removed: number
    sessions: RedisClientSession[]
  } {
    const users = new Set<AclUser>()
    for (const name of names) {
      const user = this.acl.delete(name)
      if (user) users.add(user)
    }
    const sessions = this.getConnectedClients().filter(session =>
      users.has(session.user),
    )
    for (const session of sessions) session.logOut()
    return { removed: users.size, sessions }
  }

  /** Back to the default user alone and `acl-pubsub-default`, as at startup. */
  resetAclUsers(): void {
    const names = this.acl
      .list()
      .filter(user => user !== this.acl.defaultUser)
      .map(user => user.name)
    for (const session of this.removeAclUsers(names).sessions) {
      session.kill('acl users reset')
    }
    this.acl.resetDefaults(this.startPassword)
  }

  /**
   * Flushes keyspace data only. Redis script cache is server-wide state and
   * remains intact until SCRIPT FLUSH. `flushall`: for the command, which the
   * replicas run as well.
   */
  flushAllDatabases(flushall = false): void {
    // One flush signal for the whole server, as real Redis gives FLUSHALL.
    this.clientTracking.coalesceFlush(undefined, false, () => {
      const last = this.databases.at(-1)
      for (const database of this.databases) {
        database.flush(flushall && database === last)
      }
    })
  }

  /**
   * SWAPDB: trade the contents of two databases. Every client stays in the
   * database it selected. A database swapped with itself is not touched, so
   * no WATCH of its keys is dirtied.
   */
  swapDatabases(
    firstId: number,
    secondId: number,
    client?: RedisClientSession,
  ): void {
    const first = this.databases[firstId]
    const second = this.databases[secondId]
    if (!first || !second) throw errors.dbIndexOutOfRange()
    if (first !== second) first.swapWith(second, client)
  }

  /**
   * Put the CONFIG parameters, the ACL users `requirepass` is one of and the
   * ACL log back to their state at startup. The port is the listener's:
   * `resetConfig` moves that back too.
   */
  resetSettings(): void {
    this.configValues.clear()
    this.notifyKeyspaceEvents = new Set()
    this.protoMaxBulkLen = DEFAULT_PROTO_MAX_BULK_LEN
    this.maxClients = DEFAULT_MAX_CLIENTS
    this.minReplicasToWrite = DEFAULT_MIN_REPLICAS_TO_WRITE
    this.minReplicasMaxLag = DEFAULT_MIN_REPLICAS_MAX_LAG
    this.importMode = false
    this.availabilityZone = this.startAvailabilityZone
    this.requirepassValue = this.startPassword
    this.resetAclUsers()
    this.aclLog.reset()
    this.slotStats.enabled = false
    this.requireFullCoverage = true
    this.stats.resetSettings()
  }

  /**
   * The made-up pointer DEBUG OBJECT prints for a stored value: the same for as
   * long as the value object lives.
   */
  objectAddress(value: object): string {
    let address = this.objectAddresses.get(value)
    if (address === undefined) {
      address = `0x${this.nextObjectAddress.toString(16)}`
      this.nextObjectAddress += 16
      this.objectAddresses.set(value, address)
    }
    return address
  }

  /**
   * Whether a command deletes the key or field it gives this deadline, instead
   * of storing it: one already past, but not in import mode
   * (`checkAlreadyExpired()`, valkey@9.0.0 expire.c:668).
   */
  deletesAtDeadline(expiresAt: Int64, now: number): boolean {
    return expiresAt <= now && !this.importMode
  }

  sweepExpired(now = this.clock.now()): number {
    let count = 0
    for (const database of this.databases) {
      count += database.sweepExpired(now)
    }
    return count
  }

  close(): void {
    this.closed = true
    this.stopSweeping?.()
    // Lifts a CLIENT PAUSE so its timer cannot keep the process alive.
    this.clientPause.unpause()
    this.stopActiveExpiry()
    // Frees the engine's WASM heap. dispose() swallows the engine's own
    // errors; the guard keeps any other from breaking close().
    for (const slot of Object.values(this.luaRuntimes)) {
      try {
        slot.runtime?.dispose()
      } catch {
        // The runtime is dropped either way.
      }
      slot.runtime = null
      slot.promise = null
    }
    // Outbound resources commands opened (MIGRATE's cached sockets).
    const hooks = [...this.closeHooks]
    this.closeHooks.clear()
    for (const hook of hooks) {
      hook()
    }
  }

  /**
   * Run `hook` once when the state is closed: how a command releases what it
   * keeps open past its own call (MIGRATE's cached target connections), so a
   * closed server leaves no socket or timer behind. Returns the function that
   * drops the hook again.
   */
  onClose(hook: () => void): () => void {
    this.closeHooks.add(hook)
    return () => {
      this.closeHooks.delete(hook)
    }
  }

  /**
   * Undo {@link close}: re-arm active expiry, except on a replica. Data,
   * scripts and functions survived the close, and the Lua runtime is rebuilt on
   * first use, so nothing else needs restoring. A no-op on an open state. Used
   * when a client facade that owns the state is re-opened by `connect()`, and
   * by a server that listens again.
   */
  reopen(): void {
    if (!this.closed) {
      return
    }
    this.closed = false
    this.startActiveExpiry(this.activeExpiryIntervalMs)
    this.sweepWithClock()
  }

  /** Until {@link close}: a clock may outlive the servers that go by it. */
  private sweepWithClock(): void {
    this.stopSweeping = this.clock.onSweep(() => this.runActiveExpiry())
  }

  private startActiveExpiry(intervalMs: number | false | undefined): void {
    if (intervalMs === false) {
      return
    }

    const resolvedIntervalMs = intervalMs ?? DEFAULT_ACTIVE_EXPIRY_INTERVAL_MS
    if (!Number.isInteger(resolvedIntervalMs) || resolvedIntervalMs < 1) {
      throw new Error(`Invalid active expiry interval ${resolvedIntervalMs}`)
    }

    this.scheduleActiveExpiry(resolvedIntervalMs)
  }

  private stopActiveExpiry(): void {
    if (this.activeExpiryTimer) {
      clearTimeout(this.activeExpiryTimer)
      this.activeExpiryTimer = null
    }
  }

  private scheduleActiveExpiry(intervalMs: number): void {
    // A tick still in flight across a close() + reopen() reschedules itself
    // too; keep only one timer either way.
    this.stopActiveExpiry()
    const timer = setTimeout(() => {
      this.activeExpiryTimer = null
      void this.runActiveExpiryTick(intervalMs)
    }, intervalMs)

    ;(timer as ReturnType<typeof setTimeout> & { unref?: () => void }).unref?.()
    this.activeExpiryTimer = timer
  }

  private async runActiveExpiryTick(intervalMs: number): Promise<void> {
    try {
      await this.runActiveExpiry()
    } catch {
      // Active expiry is best-effort; command reads still lazily expire keys.
    } finally {
      if (!this.closed && this.activeExpiryIntervalMs !== false) {
        this.scheduleActiveExpiry(intervalMs)
      }
    }
  }

  private async runActiveExpiry(): Promise<void> {
    if (this.closed) {
      return
    }

    // One turn per sweep of every database.
    const turn = await this.turnQueue.waitTurn()
    try {
      if (this.closed) {
        return
      }

      this.sweepExpired()
    } finally {
      turn.release()
    }
  }
}

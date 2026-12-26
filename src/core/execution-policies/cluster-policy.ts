import type { ExecutionPolicy } from './index'
import { equalsAscii } from '../ascii-case'
import { parseInt64 } from '../int64'
import {
  RedisAskError,
  RedisClusterDownError,
  RedisCommandError,
  RedisCrossSlotError,
  RedisMovedError,
  RedisTryAgainError,
  errors,
} from '../redis-error'
import { RedisResult } from '../redis-result'
import type { CommandPlan } from '../command-definition'
import type {
  RedisClientSession,
  RedisExecutionContext,
  ScriptSlotPin,
} from '../redis-context'
import type { CompatibilityProfile } from '../compatibility'
import { commandTableFlags, isWriteCommand } from '../write-command'
import type {
  RedisClusterNode,
  RedisClusterTopology,
  RedisDatabase,
} from '../../state'
import { openSlotsNode } from '../open-slots'
import { emptiedQueue } from './emptied-queue'

/** The queue of a transaction touches more than one slot. */
const CROSS_SLOT = -1

/** Redis's CMD_CHANNEL_PUBLISH and CMD_CHANNEL_SUBSCRIBE commands. */
const PUBLISH_OR_SUBSCRIBE: ReadonlySet<string> = new Set([
  'publish',
  'spublish',
  'subscribe',
  'psubscribe',
  'ssubscribe',
])

/**
 * Whether getNodeByQuery takes the command for a shard pub/sub one
 * (`pubsubshard_included`): its channels are not looked up as keys, and a
 * replica serves it for its master's slots without READONLY. Any pub/sub
 * command counts, not only a shard one: that shows in EXEC, which goes by its
 * queue, as the others have no channel to route. The flag is the subcommand's
 * own: `PUBSUB HELP` does not have it.
 */
function countsAsShardPubSub(
  plan: CommandPlan,
  profile: CompatibilityProfile,
): boolean {
  return profile.has('cluster.sunsubscribe-routed-as-key')
    ? PUBLISH_OR_SUBSCRIBE.has(plan.definition.name)
    : commandTableFlags(plan, profile).includes('pubsub')
}

/** A queued command, as far as EXEC routes by it ({@link routeQueue}). */
type QueuedCommand = {
  plan: CommandPlan
  /** `null` for a pub/sub command without a key, such as PUBLISH. */
  slot: number | null
  /** The database its keys are looked up in: the queue may SELECT. */
  database: RedisDatabase
  /**
   * It is a write (`mstate.cmd_flags & CMD_WRITE`): a READONLY replica then
   * redirects EXEC to its master.
   */
  write: boolean
  /** It is a pub/sub command ({@link countsAsShardPubSub}). */
  pubSub: boolean
  crossDb: boolean
}

type TransactionQueue = {
  commands: QueuedCommand[]
  /** The database the queue has selected so far. */
  database: RedisDatabase
}

/**
 * MOVE, or a COPY whose first option is a `DB` other than `database`: Valkey
 * 9.0 serves neither on an open slot, as it would have to look the key up in
 * the other database too (getNodeByQuery, valkey@9.0.0 cluster.c:1192-1210).
 * `DB` without a value crashes the real server there; here it counts as another
 * database.
 */
function reachesOtherDatabase(
  plan: CommandPlan,
  database: number,
  profile: CompatibilityProfile,
): boolean {
  if (!profile.has('cluster.open-slot-refuses-cross-db')) {
    return false
  }
  if (plan.definition.name !== 'copy') {
    return plan.definition.name === 'move'
  }
  const [, , option, value] = plan.rawArgs
  return (
    option !== undefined &&
    equalsAscii(option, 'db') &&
    (value === undefined || parseInt64(value.toString()) !== BigInt(database))
  )
}

/**
 * Cluster routing, and a replica's refusal of writes: what `processCommand`
 * checks before it looks at the subscribed context. A command's own refusal of
 * cluster mode is {@link createClusterCommandPolicy}'s.
 *
 * It routes for the node the command runs on (`ctx.server`), so one policy
 * serves every node; on a standalone server it does nothing.
 */
export function createClusterPolicy(): ExecutionPolicy {
  const queues = new WeakMap<RedisClientSession, TransactionQueue>()

  return {
    name: 'cluster',
    rejectsBeforeCall: true,
    beforeExecute(plan, ctx, dispatch) {
      const { clusterNode: localNode, clusterTopology: topology } = ctx.server
      if (!localNode) {
        return
      }

      const boundary = plan.definition.capabilities?.transactionBoundary
      const write = isWriteCommand(plan, ctx.server)
      const shardPubSub = countsAsShardPubSub(plan, ctx.server.profile)

      // A replica takes no writes. A script's command is refused before its
      // keys are routed (`scriptVerifyWriteCommandAllow`), a client's after
      // (processCommand), so a client's keyed write is MOVED to the master.
      const refusedWrite = write && localNode.role === 'replica'
      if (refusedWrite && ctx.inScript) {
        throw errors.readOnlyReplica()
      }

      const queueing = ctx.session.mode === 'transaction'

      // MULTI starts a queue afresh. EXEC leaves its own there: CLIENT PAUSE
      // can hold it back, and it is routed again after that.
      if (
        (boundary === 'begin' && !queueing) ||
        (boundary === 'end' && plan.definition.name !== 'exec')
      ) {
        queues.delete(ctx.session)
      }

      if (plan.definition.name === 'exec' && queueing) {
        const queue = queues.get(ctx.session)
        const slot = emptiedQueue(ctx) ? null : queuedSlot(queue)
        if (slot !== null && slot !== CROSS_SLOT) {
          dispatch.slot = slot
        }
        routeExec(queue, localNode, ctx)
      }

      // Redirection is decided here, before a command runs. SORT's BY/GET
      // cluster guard runs later, inside SORT's own option scan (#417), so a
      // stale slot map still gets a MOVED it can follow rather than a terminal
      // "denied in Cluster mode".
      //
      // A slot open for resharding is decided by which of the keys this node
      // still holds (ASK, TRYAGAIN, or served after ASKING). Valkey 9.0 looks
      // the keys up only at EXEC.
      if (ctx.server.slotStats.enabled && plan.keys.length > 0) {
        const keySlot = topology.calculateSlotForKeys(plan.keys)
        dispatch.slot = keySlot === -1 ? undefined : (keySlot ?? undefined)
      }

      // EXEC has routed the whole queue, and runs it without routing it again,
      // even once a queued command gave the slot away or changed the node's
      // role. A script's own calls are still checked.
      if (ctx.transactionReplay && !ctx.inScript) {
        return
      }

      let slot: number | null
      try {
        slot = routeCommand(plan, localNode, ctx)
      } catch (err) {
        // The refusal is processCommand's (`flagTransaction`), so it aborts
        // the transaction for WATCH too, whose own errors do not.
        if (queueing) {
          ctx.session.markTransactionDirty()
        }
        throw err
      }

      if (slot !== null && ctx.scriptSlot) {
        pinScriptSlot(ctx.scriptSlot, slot)
      }

      if (refusedWrite) {
        return RedisResult.fromError(errors.readOnlyReplica())
      }

      // Inside MULTI, remember what the queue touches; EXEC refuses a queue
      // that spans slots. A refused command, or any command after it, is not
      // queued by Redis (`queueMultiCommand` stops once the transaction is
      // dirty), so it takes no part. From 7.0 a touched WATCH stops queueing
      // too (CLIENT_DIRTY_CAS), so EXEC answers nil.
      const selects = plan.definition.name === 'select' && !plan.deferredError
      if (
        !queueing ||
        (slot === null && !shardPubSub && !selects) ||
        plan.definition.flags.includes('transaction') ||
        ctx.session.isTransactionDirty() ||
        (ctx.session.isWatchDirty() &&
          ctx.server.profile.has('transaction.watch-dirty-stops-queue'))
      ) {
        return
      }

      let queue = queues.get(ctx.session)
      if (!queue) {
        queue = { commands: [], database: ctx.db }
        queues.set(ctx.session, queue)
      }
      if (selects) {
        // One that is going to fail selects nothing.
        const { database } = plan.args as { database: number }
        queue.database = ctx.server.databases[database] ?? queue.database
        return
      }
      queue.commands.push({
        plan,
        slot,
        database: queue.database,
        write,
        pubSub: shardPubSub,
        crossDb: reachesOtherDatabase(
          plan,
          queue.database.id,
          ctx.server.profile,
        ),
      })
    },
    // The server processes the command again from the start, so it is routed
    // again: its slot can have been opened, or given away, while it waited.
    refuseRerun(plan, ctx) {
      const { clusterNode: localNode } = ctx.server
      if (!localNode || ctx.transactionReplay) {
        return
      }

      try {
        if (
          plan.definition.name === 'exec' &&
          ctx.session.mode === 'transaction'
        ) {
          routeExec(queues.get(ctx.session), localNode, ctx)
        } else {
          routeCommand(plan, localNode, ctx)
        }
      } catch (err) {
        if (!(err instanceof RedisCommandError)) {
          throw err
        }
        return err
      }
      return undefined
    },
    // Refused as it was to be queued, it is no part of the queue.
    onRerunRefused(plan, ctx) {
      const queue = queues.get(ctx.session)
      if (queue?.commands.at(-1)?.plan === plan) {
        queue.commands.pop()
      }
    },
  }
}

/** The slot of a client's or a script's command, or the error that refuses it. */
function routeCommand(
  plan: CommandPlan,
  localNode: RedisClusterNode,
  ctx: RedisExecutionContext,
): number | null {
  const { session, server } = ctx
  const { profile } = server
  const shardPubSub = countsAsShardPubSub(plan, profile)
  return validateClusterSlot(server.clusterTopology!, localNode.id, plan.keys, {
    db: ctx.db,
    client: session,
    asking: session.clusterAsking || plan.definition.flags.includes('asking'),
    migration:
      session.mode === 'transaction' && profile.has('cluster.ask-at-exec')
        ? 'defer'
        : 'keys',
    openSlotsOf: openSlotsNode(localNode, session, server),
    // MIGRATE runs on a master with the slot open, whatever its keys.
    isMigrate:
      plan.definition.name === 'migrate' && localNode.role === 'master',
    clusterDown: !shardPubSub && !server.clusterState.ok,
    lookedUpKeys: shardPubSub ? 0 : undefined,
    crossDb: reachesOtherDatabase(plan, ctx.db.id, profile),
    mixedKeysTryAgain: profile.has('cluster.migrating-mixed-keys-tryagain'),
    allowReplicaRead:
      (session.clusterReadOnly || shardPubSub) && !isWriteCommand(plan, server),
    crossSlotFirst: profile.has('cluster.crossslot-before-unserved'),
  })
}

/**
 * EXEC's own cluster check runs over the whole queue, before EXEC looks at the
 * dirty flags (getNodeByQuery treats EXEC as its queue): commands in different
 * slots answer a bare CROSSSLOT, a slot that moved since they were queued
 * MOVED, and keys of a resharded slot that went missing ASK or TRYAGAIN. Each
 * is for EXEC itself and discards the transaction, and its WATCHes. An
 * {@link emptiedQueue} has nothing to check, so EXEC goes on to abort.
 */
function routeExec(
  queue: TransactionQueue | undefined,
  localNode: RedisClusterNode,
  ctx: RedisExecutionContext,
): void {
  if (!queue || emptiedQueue(ctx)) {
    return
  }
  try {
    routeQueue(queue, localNode, ctx)
  } catch (err) {
    ctx.session.discardTransaction()
    throw err
  }
}

function routeQueue(
  queue: TransactionQueue,
  localNode: RedisClusterNode,
  ctx: RedisExecutionContext,
): void {
  const { session, server } = ctx
  const { profile } = server
  const { commands } = queue
  if (queuedSlot(queue) === CROSS_SLOT) {
    throw new RedisCrossSlotError()
  }

  const firstPubSub = commands.findIndex(({ pubSub }) => pubSub)
  const pubSub = firstPubSub !== -1 && profile.has('cluster.exec-shard-pubsub')
  // Redis notices the pub/sub command as it walks the queue, so it has looked
  // up the keys ahead of it; Valkey knows from the start.
  const lookedUp = profile.has('cluster.exec-pubsub-in-queue-order')
    ? commands.slice(0, firstPubSub)
    : []
  // Valkey 9.0 counts the keys only here. Only the client's ASKING counts:
  // EXEC's own flags are the command flags getNodeByQuery sees, so a queued
  // RESTORE-ASKING does not make it asking (redis 7.2.4 cluster.c:7419).
  validateClusterSlot(
    server.clusterTopology!,
    localNode.id,
    commands.flatMap(({ plan }) => plan.keys),
    {
      db: ctx.db,
      client: session,
      keyDatabases: commands.flatMap(({ plan, database }) =>
        plan.keys.map(() => database),
      ),
      asking: session.clusterAsking,
      migration: 'keys',
      openSlotsOf: openSlotsNode(localNode, session, server),
      clusterDown: !pubSub && !server.clusterState.ok,
      lookedUpKeys: pubSub
        ? lookedUp.reduce((count, { plan }) => count + plan.keys.length, 0)
        : undefined,
      crossDb: commands.some(({ crossDb }) => crossDb),
      mixedKeysTryAgain: profile.has('cluster.migrating-mixed-keys-tryagain'),
      allowReplicaRead:
        (session.clusterReadOnly || pubSub) &&
        !commands.some(({ write }) => write),
    },
  )
}

/** The slot of the queue's keys, {@link CROSS_SLOT}, or `null` without keys. */
function queuedSlot(queue: TransactionQueue | undefined): number | null {
  let slot: number | null = null
  for (const command of queue?.commands ?? []) {
    slot ??= command.slot
    if (command.slot !== null && command.slot !== slot) {
      return CROSS_SLOT
    }
  }
  return slot
}

/**
 * The refusals of cluster mode a command makes itself, in its own proc: MOVE,
 * and SELECT of another database than 0. They come after everything
 * `processCommand` checks (routing, the subscribed context, CLIENT PAUSE), and
 * inside MULTI only when EXEC runs the command: `MULTI; MOVE k 1; EXEC`
 * answers `MOVE is not allowed in cluster mode` in its EXEC slot.
 */
export function createClusterCommandPolicy(): ExecutionPolicy {
  return {
    name: 'cluster-command',
    beforeExecute(plan, ctx) {
      const clusterMode = plan.definition.capabilities?.clusterMode
      if (
        !clusterMode ||
        !ctx.server.clusterEnabled ||
        ctx.session.mode === 'transaction'
      ) {
        return
      }

      // A Valkey 9 cluster has databases, so there the command runs and its
      // own `DB index is out of range` answers instead.
      if (
        clusterMode !== 'forbidden' &&
        ctx.server.profile.has('cluster.multi-db')
      ) {
        return
      }

      // DB 0 is the one database of a cluster, so SELECT accepts it. MOVE is
      // refused before its database argument is parsed (a parse error waits in
      // the plan, which then has no `args`); SELECT's own parse error wins.
      if (
        clusterMode === 'singleDb' &&
        (plan.deferredError ||
          (plan.args as { database: number }).database === 0)
      ) {
        return
      }

      return RedisResult.fromError(
        new RedisCommandError(
          `${plan.definition.name.toUpperCase()} is not allowed in cluster mode`,
        ),
      )
    },
  }
}

/**
 * Redis's `scriptVerifyClusterState`: once a command's keys are known to be
 * local, a script that must keep to one slot refuses any slot but the first
 * it touched (or its declared keys').
 */
function pinScriptSlot(pin: ScriptSlotPin, slot: number): void {
  if (pin.slot === null) {
    pin.slot = slot
    return
  }
  if (pin.slot !== slot) {
    throw new RedisCommandError(
      'Script attempted to access keys that do not hash to the same slot',
    )
  }
}

type SlotRouting = {
  /** The database the keys of a resharded slot are looked up in. */
  db: RedisDatabase
  /** Whose command it is: an import source finds expired keys. */
  client: RedisClientSession
  /** The database of each key instead, where a queue has selected others. */
  keyDatabases?: readonly RedisDatabase[]
  /** The client sent ASKING, or the command is flagged `asking`. */
  asking: boolean
  /**
   * How a slot open for resharding is decided: `keys` looks the keys up
   * (getNodeByQuery), `defer` leaves that to EXEC (valkey 9.0 queueing).
   */
  migration: 'keys' | 'defer'
  /** The node whose open slots count ({@link openSlotsNode}). */
  openSlotsOf: string
  /**
   * The state of the cluster is `fail`, which refuses the keys of every slot.
   * Shard pub/sub goes on (`cluster-allow-pubsubshard-when-down`).
   */
  clusterDown: boolean
  /** MIGRATE always runs on a master with the slot open. */
  isMigrate?: boolean
  /**
   * How many of the keys, from the first, are looked up: all by default. Shard
   * channels are not keys, and a pub/sub command in EXEC's queue exempts the
   * keys too ({@link countsAsShardPubSub}).
   */
  lookedUpKeys?: number
  /** A command {@link reachesOtherDatabase}: TRYAGAIN on an open slot. */
  crossDb: boolean
  /** Present and missing keys of a MIGRATING slot are TRYAGAIN (7.0.3+). */
  mixedKeysTryAgain: boolean
  /** A replica serves the slots of its master. */
  allowReplicaRead?: boolean
  crossSlotFirst?: boolean
}

/**
 * Redis's `getNodeByQuery` (redis 7.2.4 cluster.c, valkey 9.0.0 cluster.c):
 * the slot the keys route to on this node, or the redirection or refusal.
 */
function validateClusterSlot(
  topology: RedisClusterTopology,
  localNodeId: string,
  keys: readonly Buffer[],
  options: SlotRouting,
): number | null {
  if (keys.length === 0) {
    return null
  }

  // Redis's getNodeByQuery walks the keys in order and looks the first key's
  // slot up before it compares the others, so an unserved first key answers
  // CLUSTERDOWN even when a later key is in another slot. Valkey 9.0 checks
  // that every key shares one slot first (CROSSSLOT wins there).
  const slot = topology.calculateSlot(keys[0])
  if (!options.crossSlotFirst && !topology.getSlotOwner(slot)) {
    throw new RedisClusterDownError()
  }

  if (topology.calculateSlotForKeys(keys) === -1) {
    throw new RedisCrossSlotError()
  }

  const owner = topology.getSlotOwner(slot)
  if (!owner) {
    throw new RedisClusterDownError()
  }
  if (options.clusterDown) {
    throw errors.clusterDown()
  }

  // A slot this node (or a replica's master) owns and migrates out, or one it
  // imports from its owner. Its keys decide: the source keeps serving the keys
  // it still holds and ASKs for the others, the target serves a client that
  // sent ASKING (or RESTORE-ASKING); a mix of present and missing keys is
  // TRYAGAIN, the client retries once the move is done.
  const migratingTo =
    owner.id === options.openSlotsOf
      ? topology.migratingTarget(owner.id, slot)
      : undefined
  const importing =
    !migratingTo &&
    topology.importingSource(options.openSlotsOf, slot) !== undefined
  if ((migratingTo || importing) && options.crossDb) {
    throw new RedisTryAgainError()
  }
  if ((migratingTo || importing) && options.migration !== 'keys') {
    if (options.isMigrate || (importing && options.asking)) {
      return slot
    }
  } else if (migratingTo || importing) {
    if (options.isMigrate) {
      return slot
    }

    let missing = 0
    let existing = 0
    let multipleKeys = false
    const now = options.db.clock.now()
    const lookedUpKeys = options.lookedUpKeys ?? keys.length
    for (const [index, key] of keys.entries()) {
      if (importing && !multipleKeys && !key.equals(keys[0])) {
        multipleKeys = true
      }
      if (index >= lookedUpKeys) {
        continue
      }
      const db = options.keyDatabases?.[index] ?? options.db
      if (db.withOrigin('peek', options.client).peekExists(key, now)) {
        existing++
      } else {
        missing++
      }
    }

    if (migratingTo && missing > 0) {
      if (existing > 0 && options.mixedKeysTryAgain) {
        throw new RedisTryAgainError()
      }
      throw new RedisAskError(slot, migratingTo.host, migratingTo.port)
    }

    if (importing && options.asking) {
      if (multipleKeys && missing > 0) {
        throw new RedisTryAgainError()
      }
      return slot
    }
  }

  if (owner.id === localNodeId) {
    return slot
  }

  if (
    options.allowReplicaRead &&
    topology.nodeCanServeReadonlySlot(localNodeId, slot)
  ) {
    return slot
  }

  throw new RedisMovedError(slot, owner.host, owner.port)
}

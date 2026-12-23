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
import type { RedisClientSession, ScriptSlotPin } from '../redis-context'
import type { CompatibilityProfile } from '../compatibility'
import { commandTableFlags, isWriteCommand } from '../write-command'
import type { RedisClusterTopology, RedisDatabase } from '../../state'

export type ClusterPolicyOptions = {
  localNodeId: string
  topology?: RedisClusterTopology
}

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

/** What EXEC routes the whole queue by, as `getNodeByQuery` does for EXEC. */
type QueuedRouting = {
  keys: Buffer[]
  /** The database each of `keys` is looked up in: the queue may SELECT. */
  keyDatabases: RedisDatabase[]
  /**
   * A queued command is a write (`mstate.cmd_flags & CMD_WRITE`): a READONLY
   * replica then redirects EXEC to its master.
   */
  write: boolean
  /** A queued command is a pub/sub one ({@link countsAsShardPubSub}). */
  pubSub: boolean
  /** How many of `keys` were queued ahead of the first pub/sub command. */
  keysBeforePubSub: number
  /** The database the queue has selected so far. */
  database: RedisDatabase
  /** A queued command {@link reachesOtherDatabase}. */
  crossDb: boolean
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
 */
export function createClusterPolicy(
  options: ClusterPolicyOptions,
): ExecutionPolicy {
  const transactionSlots = new WeakMap<RedisClientSession, number>()
  const transactionKeys = new WeakMap<RedisClientSession, QueuedRouting>()
  let localNodeChecked = false

  return {
    name: 'cluster',
    rejectsBeforeCall: true,
    beforeExecute(plan, ctx, dispatch) {
      const topology = options.topology ?? ctx.server.clusterTopology

      if (!localNodeChecked) {
        if (!topology.getNode(options.localNodeId)) {
          throw new Error(
            `ClusterPolicy localNodeId ${options.localNodeId} is not present in topology`,
          )
        }
        localNodeChecked = true
      }

      const capabilities = plan.definition.capabilities
      const write = isWriteCommand(plan, ctx.server)
      const shardPubSub = countsAsShardPubSub(plan, ctx.server.profile)

      // A replica takes no writes. A script's command is refused before its
      // keys are routed (`scriptVerifyWriteCommandAllow`), a client's after
      // (processCommand), so a client's keyed write is MOVED to the master.
      const refusedWrite =
        write && topology.getNode(options.localNodeId)?.role === 'replica'
      if (refusedWrite && ctx.inScript) {
        throw errors.readOnlyReplica()
      }

      const queueing = ctx.session.mode === 'transaction'

      // A transaction boundary resets the per-session queue slot: 'begin'
      // (MULTI) starts fresh, 'end' (EXEC/DISCARD) releases it once the
      // current transaction is over.
      if (
        capabilities?.transactionBoundary === 'begin' &&
        ctx.session.mode !== 'transaction'
      ) {
        transactionSlots.delete(ctx.session)
        transactionKeys.delete(ctx.session)
      }

      if (
        capabilities?.transactionBoundary === 'end' &&
        ctx.session.mode === 'transaction'
      ) {
        const queuedSlot = transactionSlots.get(ctx.session)
        const queued = transactionKeys.get(ctx.session)
        transactionSlots.delete(ctx.session)
        transactionKeys.delete(ctx.session)
        // EXEC's own cluster check runs over the whole queue, before EXEC
        // looks at the dirty flag: commands in different slots answer a bare
        // CROSSSLOT and discard the transaction (and its WATCHes). Valkey
        // 8.0 empties the queue when a command is refused, so a dirty
        // transaction has nothing to check there and aborts instead.
        if (
          plan.definition.name === 'exec' &&
          queuedSlot === CROSS_SLOT &&
          !(
            ctx.session.isTransactionDirty() &&
            ctx.server.profile.has('transaction.refusal-empties-queue')
          )
        ) {
          ctx.session.discardTransaction()
          throw new RedisCrossSlotError()
        }

        // EXEC routes the queue as one command (getNodeByQuery treats EXEC
        // as its queue), whatever the slot's state: a slot that moved since
        // its commands were queued answers MOVED, and keys of a resharded
        // slot that went missing answer ASK or TRYAGAIN, for EXEC itself,
        // which discards the transaction. Valkey 9.0 counts the keys only
        // here. Only the client's ASKING counts: EXEC's own flags are the
        // command flags getNodeByQuery sees, so a queued RESTORE-ASKING does
        // not make it asking (redis 7.2.4 cluster.c:7419).
        if (
          plan.definition.name === 'exec' &&
          queued &&
          queuedSlot !== undefined &&
          queuedSlot !== CROSS_SLOT &&
          !(
            ctx.session.isTransactionDirty() &&
            ctx.server.profile.has('transaction.refusal-empties-queue')
          )
        ) {
          dispatch.slot = queuedSlot
          const queuedPubSub =
            queued.pubSub && ctx.server.profile.has('cluster.exec-shard-pubsub')
          // Redis notices the pub/sub command as it walks the queue, so it has
          // looked up the keys ahead of it; Valkey knows from the start.
          const lookedUpKeys = ctx.server.profile.has(
            'cluster.exec-pubsub-in-queue-order',
          )
            ? queued.keysBeforePubSub
            : 0
          try {
            validateClusterSlot(topology, options.localNodeId, queued.keys, {
              db: ctx.db,
              keyDatabases: queued.keyDatabases,
              asking: ctx.session.clusterAsking,
              migration: 'keys',
              lookedUpKeys: queuedPubSub ? lookedUpKeys : undefined,
              crossDb: queued.crossDb,
              mixedKeysTryAgain: ctx.server.profile.has(
                'cluster.migrating-mixed-keys-tryagain',
              ),
              allowReplicaRead:
                (ctx.session.clusterReadOnly || queuedPubSub) && !queued.write,
            })
          } catch (err) {
            ctx.session.discardTransaction()
            throw err
          }
        }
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
        slot = validateClusterSlot(topology, options.localNodeId, plan.keys, {
          db: ctx.db,
          asking:
            ctx.session.clusterAsking ||
            plan.definition.flags.includes('asking'),
          migration:
            queueing && ctx.server.profile.has('cluster.ask-at-exec')
              ? 'defer'
              : 'keys',
          isMigrate: plan.definition.name === 'migrate',
          lookedUpKeys: shardPubSub ? 0 : undefined,
          crossDb: reachesOtherDatabase(plan, ctx.db.id, ctx.server.profile),
          mixedKeysTryAgain: ctx.server.profile.has(
            'cluster.migrating-mixed-keys-tryagain',
          ),
          allowReplicaRead:
            (ctx.session.clusterReadOnly || shardPubSub) && !write,
          crossSlotFirst: ctx.server.profile.has(
            'cluster.crossslot-before-unserved',
          ),
        })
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

      // Inside MULTI, remember which slot the queue touches; EXEC refuses a
      // queue that spans slots. A refused command, or any command after it,
      // is not queued by Redis (`queueMultiCommand` stops once the
      // transaction is dirty), so it takes no part. From 7.0 a touched WATCH
      // stops queueing too (CLIENT_DIRTY_CAS), so EXEC answers nil.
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

      if (slot !== null) {
        const queuedSlot = transactionSlots.get(ctx.session)
        if (queuedSlot === undefined) {
          transactionSlots.set(ctx.session, slot)
        } else if (queuedSlot !== slot) {
          transactionSlots.set(ctx.session, CROSS_SLOT)
        }
      }

      let queued = transactionKeys.get(ctx.session)
      if (!queued) {
        queued = {
          keys: [],
          keyDatabases: [],
          write: false,
          pubSub: false,
          keysBeforePubSub: 0,
          database: ctx.db,
          crossDb: false,
        }
        transactionKeys.set(ctx.session, queued)
      }
      if (selects) {
        // One that is going to fail selects nothing.
        const { database } = plan.args as { database: number }
        queued.database = ctx.server.databases[database] ?? queued.database
        return
      }
      queued.crossDb ||= reachesOtherDatabase(
        plan,
        queued.database.id,
        ctx.server.profile,
      )
      for (const key of plan.keys) {
        queued.keys.push(key)
        queued.keyDatabases.push(queued.database)
      }
      queued.write ||= write
      queued.pubSub ||= shardPubSub
      if (!queued.pubSub) {
        queued.keysBeforePubSub = queued.keys.length
      }
    },
  }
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
  /** The database of each key instead, where a queue has selected others. */
  keyDatabases?: readonly RedisDatabase[]
  /** The client sent ASKING, or the command is flagged `asking`. */
  asking: boolean
  /**
   * How a slot open for resharding is decided: `keys` looks the keys up
   * (getNodeByQuery), `defer` leaves that to EXEC (valkey 9.0 queueing).
   */
  migration: 'keys' | 'defer'
  /** MIGRATE always runs on a node with the slot open. */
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

  // A slot this node owns and migrates out, or one it imports from its
  // owner. Its keys decide: the source keeps serving the keys it still
  // holds and ASKs for the others, the target serves a client that sent
  // ASKING (or RESTORE-ASKING); a mix of present and missing keys is
  // TRYAGAIN, the client retries once the move is done.
  const migratingTo =
    owner.id === localNodeId
      ? topology.migratingTarget(localNodeId, slot)
      : undefined
  const importing =
    !migratingTo && topology.importingSource(localNodeId, slot) !== undefined
  if ((migratingTo || importing) && options.crossDb) {
    throw new RedisTryAgainError()
  }
  if ((migratingTo || importing) && options.migration !== 'keys') {
    if (migratingTo || options.asking || options.isMigrate) {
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
      if (db.peekExists(key, now)) {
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

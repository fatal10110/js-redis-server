import { equalsAscii } from '../core/ascii-case'
import { errors, RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { subcommandSyntaxError } from '../core/subcommand-errors'
import {
  REDIS_CLUSTER_SLOT_COUNT,
  type RedisClusterNode,
  type RedisServerState,
} from '../state'
import { disconnectBlockedClients, redirectBlockedClients } from './blocking'
import {
  dropShardSubscribers,
  resetSlotStats,
  runInBothTurns,
} from './cluster-slot-owner'

// CLUSTER REPLICATE <node-id> and CLUSTER FAILOVER: the nodes change roles.
//
// No node waits for the turn of another while it holds its own: two replicas of
// one master that both fail over would wait for each other for good.

/**
 * CLUSTER REPLICATE `<node-id>` (redis@7.2.4 cluster.c:6290, valkey@9.0.0
 * cluster_legacy.c:7721). A real replica connects to its new master after the
 * reply; here it has the data at once.
 */
export function clusterReplicate(
  target: RedisClusterNode,
  server: RedisServerState,
): RedisResult {
  const node = server.clusterNode
  const master = server.clusterNodeState(target.id)
  if (!node || !master) return RedisResult.ok()

  if (target.id === node.id) {
    throw new RedisCommandError("Can't replicate myself")
  }
  if (target.role !== 'master') {
    throw new RedisCommandError('I can only replicate a master, not a replica.')
  }
  const empty =
    node.slots.length === 0 &&
    server.databases.every(database => database.size() === 0)
  if (node.role === 'master' && !empty) {
    throw new RedisCommandError(
      'To set a master the node must be empty and without assigned slots.',
    )
  }
  if (
    node.masterId === target.id &&
    server.profile.has('cluster.replicate-same-master-noop')
  ) {
    return RedisResult.ok()
  }

  const followers = server.replicas.map(({ state }) => state)
  follow(server, master)
  if (server.profile.has('cluster.no-sub-replicas')) {
    void server.runInTurn(() => followAll(followers, server, master))
  }
  return RedisResult.ok()
}

/**
 * CLUSTER FAILOVER [FORCE|TAKEOVER] (redis@7.2.4 cluster.c:6363, valkey@9.0.0
 * cluster_legacy.c:7774). TAKEOVER makes the replica the master at once; the
 * others ask for the votes of the masters, always given here, so the roles
 * change once this command, or the EXEC or script it is in, is over. Without an
 * option the replica first applies what its master has sent.
 */
export function clusterFailover(
  subcommand: Buffer,
  options: readonly Buffer[],
  server: RedisServerState,
): RedisResult {
  const { master, profile, replication } = server
  if (options.length > 1 && !profile.has('cluster.failover-many-options')) {
    throw subcommandSyntaxError('CLUSTER', subcommand, profile)
  }
  const takeover = options.some(option => equalsAscii(option, 'takeover'))
  if (
    !options.every(
      option => equalsAscii(option, 'force') || equalsAscii(option, 'takeover'),
    )
  ) {
    throw errors.syntax()
  }
  if (!master) {
    throw new RedisCommandError('You should send CLUSTER FAILOVER to a replica')
  }

  if (takeover) {
    const followers = [master, ...siblings(server, master)]
    const followed = replaceMaster(server, master, true)
    if (followed) {
      void server.runInTurn(() => followAll(followers, master, server))
    }
    return RedisResult.ok()
  }

  const caughtUp = options.length === 0
  void server.runInTurn(() => {
    // The nodes may have changed roles since, and again before both turns come.
    const current = server.master
    if (!current) return
    void runInBothTurns(server, current, () => {
      if (server.master !== current || !mayFailOver(server, current)) return
      if (caughtUp) {
        server.replicationLink?.catchUp()
        replication.moveTo(current.replication.offset)
      }
      const others = siblings(server, current)
      replaceMaster(server, current, false)
      follow(current, server)
      followAll(others, current, server)
    })
  })
  return RedisResult.ok()
}

/** The other replicas of `master`. */
function siblings(
  server: RedisServerState,
  master: RedisServerState,
): RedisServerState[] {
  return master.replicas
    .map(({ state }) => state)
    .filter(state => state !== server)
}

function hasSlots(server: RedisServerState): boolean {
  const node = server.clusterNode
  return node?.role === 'master' && node.slots.length > 0
}

/** Whether an election can make `server` the master in place of `master`. */
function mayFailOver(
  server: RedisServerState,
  master: RedisServerState,
): boolean {
  // One that is a replica by now has been replaced already.
  return (
    hasSlots(master) ||
    (master.nodeRole === 'master' &&
      server.profile.has('cluster.slotless-master-failover'))
  )
}

/**
 * `clusterFailoverReplaceYourMaster`: `server` is the master now, `master` one
 * without slots.
 *
 * @returns whether the rest of the shard is to follow the new master: it does
 * because of the slots it takes, so in Redis not without any.
 */
function replaceMaster(
  server: RedisServerState,
  master: RedisServerState,
  takeover: boolean,
): boolean {
  const { clusterNode: node, clusterTopology: topology, profile } = server
  const former = master.clusterNode
  if (!node || !former) return false
  const followed = mayFailOver(server, master)

  server.takeOver()
  if (takeover) topology.claimGreatestEpoch(node.id)
  else topology.startEpoch(node.id)
  if (profile.has('cluster.replica-open-slots')) {
    topology.handOpenSlotsOver(former.id, node.id)
  }
  const slots = node.slots.flatMap(([min, max]) =>
    Array.from({ length: max - min + 1 }, (_, index) => min + index),
  )
  for (const slot of slots) resetSlotStats(server, slot, true)
  dropShardSubscribers(server, slots, former.id)
  return followed
}

/** `clusterSetMaster`: the node becomes a replica of `master`. */
function follow(server: RedisServerState, master: RedisServerState): void {
  const { clusterTopology: topology, profile } = server
  const redirects = profile.has('cluster.new-replica-redirects-blocked')
  // Ahead of the copy, whose flush would answer an XREADGROUP.
  if (!redirects) disconnectBlockedClients(server)
  // valkey@9.0.0 cluster_migrateslots.c:1802.
  server.slotMigrations.finishAll(
    'failed',
    'Slots are no longer owned by myself',
  )
  server.follow(master)
  if (redirects) redirectBlockedClients(server)

  const masterId = master.clusterNode?.id
  if (masterId && profile.has('cluster.follower-drops-shard-channels')) {
    for (let slot = 0; slot < REDIS_CLUSTER_SLOT_COUNT; slot++) {
      if (!topology.nodeOwnsSlot(masterId, slot)) {
        server.dropShardSubscribers(slot)
      }
    }
  }
}

/**
 * Each of `nodes`, `former` and its replicas, follows `master`, or who has its
 * place by then, in a turn of its own: unless it has slots, or another master.
 */
function followAll(
  nodes: readonly RedisServerState[],
  former: RedisServerState,
  master: RedisServerState,
): void {
  const left = (node: RedisServerState) =>
    node.nodeRole === 'master' ? !hasSlots(node) : node.master === former
  for (const node of nodes) {
    void node.runInTurn(() => {
      // Another node may have replaced `master` while this one was busy.
      let current = master
      while (current.master) current = current.master
      if (current !== node && left(node)) follow(node, current)
    })
  }
}

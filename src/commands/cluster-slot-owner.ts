import {
  keyHashSlot,
  type RedisDatabase,
  type RedisServerState,
} from '../state'
import { redirectBlockedClients } from './blocking'

// What a slot that changes hands does to its keys, clients and counters, for
// CLUSTER SETSLOT and MIGRATESLOTS.

/** The keys of `db` that hash to `slot`, in the database's order. */
export function keysInSlot(db: RedisDatabase, slot: number): Buffer[] {
  return db.keys().filter(key => keyHashSlot(key) === slot)
}

/**
 * The shard subscribers of a slot that changed hands: at once on the node
 * asked, and in the next turn of the others, ahead of the clients that follow
 * the slot there. (A real owner told `NODE <itself>` drops its own too, which
 * would hit here the subscribers that already followed the slot to its new
 * owner, when that one is told last.)
 */
export function dropShardSubscribers(
  server: RedisServerState,
  slot: number,
  previousOwnerId: string,
): void {
  // Before 7.2.2 only the nodes of the shard that had the slot look.
  const affected = ({ clusterNode }: RedisServerState) =>
    server.profile.has('cluster.slot-change-unsubscribes-anywhere') ||
    (clusterNode?.masterId ?? clusterNode?.id) === previousOwnerId
  if (affected(server)) {
    server.dropShardSubscribers(slot)
  }
  for (const peer of clusterPeers(server).filter(affected)) {
    void peer.runInTurn(() => peer.dropShardSubscribers(slot))
  }
}

/**
 * Every node looks for blocked clients to redirect from its cron
 * (`clientsCronHandleTimeout`), so not before this command, or the EXEC it is
 * in, is over: a slot that left and came back in one EXEC redirects nobody.
 */
export function redirectAfterThisCommand(server: RedisServerState): void {
  void server.runInTurn(() => {
    redirectBlockedClients(server)
    for (const peer of clusterPeers(server)) {
      void peer.runInTurn(() => redirectBlockedClients(peer))
    }
  })
}

function clusterPeers(server: RedisServerState): RedisServerState[] {
  return server.clusterTopology.nodes.flatMap(({ id }) => {
    const node = server.clusterNodeState(id)
    return node && node !== server ? [node] : []
  })
}

/** A slot's counters start over on every node that sees it change hands. */
export function resetSlotStats(
  server: RedisServerState,
  slot: number,
  moved: boolean,
): void {
  server.slotStats.reset(slot)
  if (!moved) return
  for (const node of server.clusterTopology.nodes) {
    server.clusterNodeState(node.id)?.slotStats.reset(slot)
  }
}

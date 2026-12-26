import {
  keyHashSlot,
  type RedisDatabase,
  type RedisServerState,
} from '../state'
import { redirectBlockedClients, serveReadyKeys } from './blocking'

// What a slot that changes hands does to its keys, clients and counters, for
// CLUSTER SETSLOT, MIGRATESLOTS, ADDSLOTS, DELSLOTS and FLUSHSLOTS.

/**
 * The keys of `db` that hash to `slot`, in the database's order, those that
 * expired but are still stored included.
 */
export function keysInSlot(db: RedisDatabase, slot: number): Buffer[] {
  return db
    .storedEntries()
    .map(({ key }) => key)
    .filter(key => keyHashSlot(key) === slot)
}

/**
 * The shard subscribers of slots that changed hands: at once on the node
 * asked, and in the next turn of the others, ahead of the clients that follow
 * a slot there. (A real owner told `NODE <itself>` drops its own too, which
 * would hit here the subscribers that already followed the slot to its new
 * owner, when that one is told last.)
 */
export function dropShardSubscribers(
  server: RedisServerState,
  slots: readonly number[],
  previousOwnerId: string,
): void {
  const drop = (node: RedisServerState) => {
    for (const slot of slots) node.dropShardSubscribers(slot)
  }
  // Before 7.2.2 only the nodes of the shard that had the slot look.
  const affected = ({ clusterNode }: RedisServerState) =>
    server.profile.has('cluster.slot-change-unsubscribes-anywhere') ||
    (clusterNode?.masterId ?? clusterNode?.id) === previousOwnerId
  if (affected(server)) {
    drop(server)
  }
  for (const peer of clusterPeers(server).filter(affected)) {
    void peer.runInTurn(() => drop(peer))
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

/**
 * The keys the old owner of a slot still holds when another node is told the
 * slot has moved. It deletes them once it hears so (`delKeysInSlot`), which
 * here is after this command, or the EXEC it is in, unless the slot is back by
 * then.
 */
export function dropLostKeysAfterThisCommand(
  server: RedisServerState,
  slot: number,
  previousOwnerId: string,
): void {
  const owner = server.clusterNodeState(previousOwnerId)
  if (!owner || owner === server) return
  void server.runInTurn(() => {
    void owner.runInTurn(() => {
      if (!owner.clusterTopology.nodeOwnsSlot(previousOwnerId, slot)) {
        dropLostKeys(owner, slot)
      }
    })
  })
}

/**
 * Run `work` under the turns of two nodes. Always taken in the same order, so
 * two such calls cannot wait for each other. Never call it, or wait for it,
 * while holding a turn; the nodes may have changed by the time `work` runs.
 */
export async function runInBothTurns(
  one: RedisServerState,
  other: RedisServerState,
  work: () => void,
): Promise<void> {
  const { nodes } = one.clusterTopology
  const order = (server: RedisServerState) =>
    nodes.findIndex(node => node.id === server.clusterNode?.id)
  const [first, second] =
    order(one) < order(other) ? [one, other] : [other, one]
  await first.runInTurn(() => second.runInTurn(work))
}

function dropLostKeys(owner: RedisServerState, slot: number): void {
  const signalled = owner.profile.has('cluster.lost-keys-signalled')
  // Ahead of the keys, whose deletion would answer an XREADGROUP.
  if (signalled) redirectBlockedClients(owner)
  for (const database of owner.databases) {
    for (const key of keysInSlot(database, slot)) {
      if (signalled) database.handOver(key)
      else database.dropUnsignalled(key)
    }
  }
  // Before 7.2 it does answer one, on 7.0, ahead of the redirection.
  if (!signalled) serveReadyKeys(owner)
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

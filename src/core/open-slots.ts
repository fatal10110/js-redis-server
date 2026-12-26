import type { RedisClusterNode, RedisServerState } from '../state'
import type { RedisClientSession } from './redis-context'

/**
 * The id of the node whose open slots (`CLUSTER SETSLOT`) `node` has. A Valkey
 * 8.0 replica has those of its master, which replicates CLUSTER SETSLOT.
 */
export function openSlotsHolder(
  node: RedisClusterNode,
  server: RedisServerState,
): string {
  return node.role === 'replica' &&
    node.masterId !== undefined &&
    server.profile.has('cluster.replica-open-slots')
    ? node.masterId
    : node.id
}

/**
 * The id of the node whose open slots count for a client of `node`: a replica
 * goes by its own for a READONLY client only (getNodeByQuery, valkey@8.0.0
 * cluster.c:1065).
 */
export function openSlotsNode(
  node: RedisClusterNode,
  session: Pick<RedisClientSession, 'clusterReadOnly'>,
  server: RedisServerState,
): string {
  return session.clusterReadOnly ? openSlotsHolder(node, server) : node.id
}

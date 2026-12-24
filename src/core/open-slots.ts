import type { RedisClusterNode, RedisServerState } from '../state'
import type { RedisClientSession } from './redis-context'

/**
 * The id of the node whose open slots (`CLUSTER SETSLOT`) count for a client of
 * `node`. A Valkey 8.0 replica has those of its master, which replicates CLUSTER
 * SETSLOT, and goes by them for a READONLY client (getNodeByQuery,
 * valkey@8.0.0 cluster.c:1065).
 */
export function openSlotsNode(
  node: RedisClusterNode,
  session: Pick<RedisClientSession, 'clusterReadOnly'>,
  server: RedisServerState,
): string {
  return node.role === 'replica' &&
    node.masterId !== undefined &&
    session.clusterReadOnly &&
    server.profile.has('cluster.replica-open-slots')
    ? node.masterId
    : node.id
}

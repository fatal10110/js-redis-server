import {
  ClientSession,
  encodeRedisResult,
  type RedisResult,
} from '../src/internal'
import { buildClusterNodes } from '../src/cluster'
import type { ServerClock } from '../src/core/clock'
import type { CompatibilitySpec } from '../src/core/compatibility/profile'

/** Seeds the node ids, so that {@link masterIds} are known ahead. */
const NODE_ID_SEED = 858

/**
 * An in-process cluster whose connections answer the reply's bytes, for
 * comparing them with a real one's.
 */
export function createByteCluster(
  compatibility: CompatibilitySpec,
  options: {
    masters?: number
    replicasPerMaster?: number
    databasesPerNode?: number
    randomSeed?: number
    replicaUpdateDelayMs?: number
    enableDebugCommand?: 'yes'
    clock?: ServerClock
  } = {},
) {
  const { nodes, topology, replicationLinks } = buildClusterNodes({
    masters: 1,
    basePort: 7000,
    compatibility,
    randomSeed: NODE_ID_SEED,
    ...options,
  })
  return {
    nodes,
    topology,
    replicationLinks,
    /** A new connection to a node; `command` is split at its spaces. */
    connect(node = nodes[0]) {
      const session = new ClientSession({
        server: node.state,
        executor: node.executor,
      })
      const encode = (result: RedisResult) =>
        encodeRedisResult(result, {
          version: session.protocolVersion,
          profile: node.state.profile,
        }).toString()
      const run = async (command: string | string[]): Promise<string> => {
        const words = Array.isArray(command) ? command : command.split(' ')
        const [name, ...args] = words.map(word => Buffer.from(word))
        const result = await session.execute(name, args)
        const reply = encode(result)
        result.options?.afterReply?.()
        return reply
      }
      return Object.assign(run, {
        session,
        /** The pushes sent since the last call. */
        pushes: () => session.takePushes().map(encode).join(''),
      })
    },
    close() {
      replicationLinks.forEach(link => link.close())
      nodes.forEach(({ state }) => state.close())
    },
  }
}

/** The ids of the first three masters of every {@link createByteCluster}. */
export const masterIds: readonly string[] = (() => {
  const cluster = createByteCluster('redis-8.0', { masters: 3 })
  cluster.close()
  return cluster.nodes.map(node => node.id)
})()

export type ByteClient = ReturnType<
  ReturnType<typeof createByteCluster>['connect']
>

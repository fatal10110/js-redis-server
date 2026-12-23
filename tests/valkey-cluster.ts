import {
  ClientSession,
  encodeRedisResult,
  type RedisResult,
} from '../src/internal'
import { buildClusterNodes } from '../src/cluster'
import type { CompatibilitySpec } from '../src/core/compatibility/profile'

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
  } = {},
) {
  const { nodes, topology, replicationLinks } = buildClusterNodes({
    masters: 1,
    basePort: 7000,
    compatibility,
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
        nodeRole: node.role,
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

export type ByteClient = ReturnType<
  ReturnType<typeof createByteCluster>['connect']
>

import { ClientSession, encodeRedisResult } from '../src/internal'
import { buildClusterNodes } from '../src/cluster'

/**
 * An in-process cluster whose connections answer the reply's bytes, for
 * comparing them with a real one's.
 */
export function createByteCluster(
  compatibility: 'redis-7.2' | 'redis-8.0' | 'valkey-8.0' | 'valkey-9.0',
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
      const run = async (command: string | string[]): Promise<string> => {
        const words = Array.isArray(command) ? command : command.split(' ')
        const [name, ...args] = words.map(word => Buffer.from(word))
        const result = await session.execute(name, args)
        const reply = encodeRedisResult(result, {
          version: session.protocolVersion,
          profile: node.state.profile,
        }).toString()
        result.options?.afterReply?.()
        return reply
      }
      return Object.assign(run, {
        /** The pushes sent since the last call. */
        pushes: () =>
          session
            .takePushes()
            .map(({ encoded }) => encoded?.toString())
            .join(''),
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

import { describe, test } from 'node:test'
import assert from 'node:assert'
import { ClientSession } from '../src/internal'
import { buildClusterNodes } from '../src/cluster'

// #860: SORT's cluster guard refuses a BY or GET pattern before the key is
// looked up. Counted on one-node clusters of redis-server 6.2.14, 7.0.15, 8.0.0
// and valkey-server 9.0.0.
describe('SORT refused by the cluster guard looks nothing up', () => {
  for (const compatibility of [
    'redis-6.2',
    'redis-7.0',
    'redis-8.0',
    'valkey-9.0',
  ] as const) {
    test(compatibility, async () => {
      const {
        nodes: [node],
        replicationLinks,
      } = buildClusterNodes({
        masters: 1,
        replicasPerMaster: 0,
        basePort: 7000,
        compatibility,
      })
      const session = new ClientSession({
        server: node.state,
        executor: node.executor,
        nodeRole: node.role,
      })
      const run = async (line: string) => {
        const [name, ...rest] = line.split(' ').map(arg => Buffer.from(arg))
        return (await session.execute(name, rest)).value
      }
      const { stats } = node.state
      const counted = () => [stats.keyspaceHits, stats.keyspaceMisses]
      try {
        await run('RPUSH list 1')
        for (const key of ['list', 'missing']) {
          for (const option of ['BY', 'GET']) {
            const reply = await run(`SORT ${key} ${option} b*`)
            assert.ok(
              reply.kind === 'error' && /denied in Cluster/.test(reply.message),
            )
          }
        }
        assert.deepStrictEqual(counted(), [0, 0])
        await run('SORT list')
        await run('SORT missing')
        assert.deepStrictEqual(counted(), [1, 1])
      } finally {
        for (const link of replicationLinks) link.close()
        node.state.close()
      }
    })
  }
})

import { describe, test } from 'node:test'
import assert from 'node:assert'
import { createNodeRedisMock } from '../../src/client-mocks/node-redis-mock'

// #960: a slot no node owns. The errors are those of node-redis against real
// nodes. `b` hashes to slot 3300, `a` to 15495.

const unserved = { message: 'CLUSTERDOWN Hash slot not served' }

for (const replicas of [0, 1]) {
  describe(`node-redis mock: a slot without an owner, ${replicas} replicas`, () => {
    test('its commands reject with CLUSTERDOWN, writes and reads', async () => {
      const cluster = await createNodeRedisMock({
        cluster: { masters: 3, replicas, useReplicas: replicas > 0 },
      })
      try {
        await cluster.set('b', 'v')
        await cluster.sendCommand('b', false, ['CLUSTER', 'DELSLOTS', '3300'])
        assert.strictEqual(cluster.slots[3300], undefined)
        assert.strictEqual(cluster.replicas.length, 3 * replicas)

        // Twice, so that a replica gets its turn.
        for (let turn = 0; turn < 2; turn++) {
          await assert.rejects(cluster.set('b', 'v'), unserved)
          await assert.rejects(cluster.get('b'), unserved)
          await assert.rejects(cluster.hGetAll('b'), unserved)
          await assert.rejects(cluster.sPublish('b', 'x'), unserved)
          await assert.rejects(cluster.multi().get('b').exec(), unserved)
          await assert.rejects(cluster.multi().set('b', 'v').exec(), unserved)
          await assert.rejects(cluster.get('a'), {
            message: 'CLUSTERDOWN The cluster is down',
          })
        }

        const owner = await cluster.nodeClient(cluster.masters[0])
        await owner.sendCommand(['CLUSTER', 'ADDSLOTS', '3300'])
        assert.strictEqual(await cluster.get('b'), 'v')
      } finally {
        await cluster.close()
      }
    })
  })
}

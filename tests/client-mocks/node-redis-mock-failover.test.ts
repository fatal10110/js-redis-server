import { describe, test } from 'node:test'
import assert from 'node:assert'
import { createNodeRedisMock } from '../../src/client-mocks/node-redis-mock'

// #960: the roles node-redis sees after a CLUSTER FAILOVER, checked with
// node-redis 6.4 over TCP. `k` hashes to slot 7629.

describe('node-redis mock: CLUSTER FAILOVER', () => {
  test('with useReplicas the clients follow the new roles', async () => {
    const cluster = await createNodeRedisMock({
      cluster: { masters: 1, replicas: 1, useReplicas: true },
    })
    try {
      const [old] = cluster.masters
      const [next] = cluster.replicas
      const failOver = async (id: string) => {
        const client = await cluster.nodeClient({ id })
        assert.strictEqual(
          await client.sendCommand(['CLUSTER', 'FAILOVER']),
          'OK',
        )
        await new Promise(resolve => setImmediate(resolve))
      }
      const assertRoles = async (
        master: typeof old,
        replica: typeof old,
        value: string,
      ) => {
        assert.strictEqual(await cluster.set('k', value), 'OK')
        assert.deepStrictEqual(cluster.masters, [master])
        assert.deepStrictEqual(cluster.replicas, [replica])
        assert.strictEqual(master.readonly, false)
        assert.strictEqual(replica.readonly, true)
        const onReplica = await cluster.nodeClient(replica)
        assert.strictEqual(await onReplica.get('k'), value)
        await assert.rejects(onReplica.set('k', 'x'), /MOVED /)
        // Twice, so that each node of the shard gets its turn.
        assert.strictEqual(await cluster.get('k'), value)
        assert.strictEqual(await cluster.get('k'), value)
      }

      await assertRoles(old, next, '1')
      const before = await cluster.nodeClient(old)
      await failOver(next.id)
      await assertRoles(next, old, '2')
      assert.notStrictEqual(await cluster.nodeClient(old), before)
      assert.strictEqual(before.isOpen, false)

      await failOver(old.id)
      await assertRoles(old, next, '3')
    } finally {
      await cluster.close()
    }
  })

  test('shard channels move to the new master', async () => {
    const cluster = await createNodeRedisMock({
      cluster: { masters: 1, replicas: 1, useReplicas: true },
    })
    try {
      const got: string[] = []
      await cluster.sSubscribe('k', message => got.push(message))
      const replica = await cluster.nodeClient(cluster.replicas[0])
      await replica.sendCommand(['CLUSTER', 'FAILOVER'])
      await new Promise(resolve => setTimeout(resolve, 20))
      await cluster.sPublish('k', 'after')
      await new Promise(resolve => setTimeout(resolve, 20))
      assert.deepStrictEqual(got, ['after'])
    } finally {
      await cluster.close()
    }
  })
})

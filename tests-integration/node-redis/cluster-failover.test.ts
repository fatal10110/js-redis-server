import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { RedisClientType, RedisClusterType } from 'redis'
import { TestRunner } from '../test-config'
import {
  connectToNodeRedisEndpoint,
  eventually,
  findNodeRedisSlotMasterAndReplica,
  randomKey,
} from '../utils'

/**
 * #960: CLUSTER FAILOVER under a live node-redis cluster client. It writes all
 * the time while a replica takes the place of its master, and again while the
 * old master takes it back, so the cluster is left as it was.
 */
const testRunner = new TestRunner()

describe(`Cluster failover (node-redis, ${testRunner.getBackendName()})`, () => {
  let cluster: RedisClusterType

  before(async () => {
    cluster = (await testRunner.setupNodeRedisCluster({
      masters: 3,
      replicasPerMaster: 1,
    })) as RedisClusterType
  })

  after(() => testRunner.cleanup())

  test('the client goes on writing, and no write is lost', async () => {
    const key = `failover:${randomKey()}`
    const endpoints = await findNodeRedisSlotMasterAndReplica(cluster, key)
    const old = await connectToNodeRedisEndpoint(endpoints.master)
    const next = await connectToNodeRedisEndpoint(endpoints.replica)
    const role = (client: RedisClientType) =>
      client.sendCommand(['ROLE']) as unknown as Promise<unknown[]>
    let written = 0

    const failOver = async (from: RedisClientType, to: RedisClientType) => {
      // A real replica refuses it while its link to the master is down.
      await eventually(async () =>
        assert.strictEqual(await to.sendCommand(['CLUSTER', 'FAILOVER']), 'OK'),
      )
      await eventually(
        async () => {
          assert.strictEqual(await cluster.incr(key), ++written)
          assert.strictEqual((await role(to))[0], 'master')
          const [name, , , state] = await role(from)
          assert.deepStrictEqual([name, state], ['slave', 'connected'])
        },
        { retries: 200, retryDelayMs: 50 },
      )
      assert.strictEqual(await cluster.incr(key), ++written)
      assert.strictEqual(await to.get(key), String(written))
      await assert.rejects(from.incr(key), /MOVED /)
    }

    try {
      await failOver(old, next)
      await failOver(next, old)
      assert.strictEqual(await cluster.del(key), 1)
    } finally {
      old.destroy()
      next.destroy()
    }
  })
})

import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { RedisClientType, RedisClusterType } from 'redis'
import { TestRunner } from '../test-config'
import {
  clusterNodesEndpoints,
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
    const everyNode = await Promise.all(
      clusterNodesEndpoints(
        String(await old.sendCommand(['CLUSTER', 'NODES'])),
      ).map(endpoint => connectToNodeRedisEndpoint(endpoint)),
    )
    let written = 0

    const failOver = async (from: RedisClientType, to: RedisClientType) => {
      const id = String(await to.sendCommand(['CLUSTER', 'MYID']))
      const formerId = String(await from.sendCommand(['CLUSTER', 'MYID']))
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
      // The cluster bus takes seconds to tell every node. Until then the way back
      // fails: a real replica answers OK, but its master ignores the request, and
      // the other masters give it no vote (redis@8.0.0
      // src/cluster_legacy.c:3234, 4017). The next test file needs it as well.
      await eventually(
        async () => {
          for (const node of everyNode) {
            assert.match(
              String(await node.sendCommand(['CLUSTER', 'NODES'])),
              new RegExp(`^${formerId} .*slave ${id} `, 'm'),
            )
          }
        },
        { retries: 200 },
      )
    }

    try {
      await failOver(old, next)
      await failOver(next, old)
      assert.strictEqual(await cluster.del(key), 1)
    } finally {
      for (const node of [old, next, ...everyNode]) node.destroy()
    }
  })
})

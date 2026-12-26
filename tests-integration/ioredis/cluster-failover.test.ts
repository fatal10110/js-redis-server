import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { Cluster, Redis } from 'ioredis'
import { TestRunner } from '../test-config'
import {
  clusterNodesEndpoints,
  connectToEndpoint,
  eventually,
  findSlotMasterAndReplica,
  randomKey,
} from '../utils'

/**
 * #960: CLUSTER FAILOVER under a live ioredis cluster client. It writes all the
 * time while a replica takes the place of its master, and again while the old
 * master takes it back, so the cluster is left as it was.
 */
const testRunner = new TestRunner()

describe(`Cluster failover (ioredis, ${testRunner.getBackendName()})`, () => {
  let cluster: Cluster

  before(async () => {
    cluster = await testRunner.setupIoredisCluster('', {
      masters: 3,
      replicasPerMaster: 1,
    })
  })

  after(() => testRunner.cleanup())

  test('the client goes on writing, and no write is lost', async () => {
    const key = `failover:${randomKey()}`
    const endpoints = await findSlotMasterAndReplica(cluster, key)
    const old = await connectToEndpoint(endpoints.master)
    const next = await connectToEndpoint(endpoints.replica)
    const everyNode = await Promise.all(
      clusterNodesEndpoints(String(await old.cluster('NODES'))).map(endpoint =>
        connectToEndpoint(endpoint),
      ),
    )
    let written = 0

    const failOver = async (from: Redis, to: Redis) => {
      const id = String(await to.cluster('MYID'))
      const formerId = String(await from.cluster('MYID'))
      // A real replica refuses it while its link to the master is down.
      await eventually(async () =>
        assert.strictEqual(await to.cluster('FAILOVER'), 'OK'),
      )
      await eventually(
        async () => {
          assert.strictEqual(await cluster.incr(key), ++written)
          assert.strictEqual((await to.role())[0], 'master')
          const [role, , , state] = await from.role()
          assert.deepStrictEqual([role, state], ['slave', 'connected'])
        },
        { retries: 200, retryDelayMs: 50 },
      )
      assert.strictEqual(await cluster.incr(key), ++written)
      assert.strictEqual(await to.get(key), String(written))
      await assert.rejects(from.incr(key), /^ReplyError: MOVED /)
      // The cluster bus takes seconds to tell every node. Until then the way back
      // fails: a real replica answers OK, but its master ignores the request, and
      // the other masters give it no vote (redis@8.0.0
      // src/cluster_legacy.c:3234, 4017). The next test file needs it as well.
      await eventually(
        async () => {
          for (const node of everyNode) {
            assert.match(
              String(await node.cluster('NODES')),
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
      for (const node of [old, next, ...everyNode]) node.disconnect()
    }
  })
})

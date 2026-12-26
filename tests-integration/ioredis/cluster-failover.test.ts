import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { Cluster, Redis } from 'ioredis'
import { TestRunner } from '../test-config'
import {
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
    let written = 0

    const failOver = async (from: Redis, to: Redis) => {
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
    }

    try {
      await failOver(old, next)
      await failOver(next, old)
      assert.strictEqual(await cluster.del(key), 1)
    } finally {
      old.disconnect()
      next.disconnect()
    }
  })
})

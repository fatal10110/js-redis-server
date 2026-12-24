import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import type { RedisClusterType } from 'redis'
import { TestRunner } from '../test-config'
import { connectToNodeRedisSlotOwner, randomKey } from '../utils'

const testRunner = new TestRunner()

// LATENCY (#337) and LOLWUT (#338) through node-redis' typed methods. The exact
// replies are in tests-integration/compatibility/latency-lolwut.test.ts.
describe(`LATENCY and LOLWUT Integration (node-redis, ${testRunner.getBackendName()})`, () => {
  let client: RedisClusterType

  before(async () => {
    client = (await testRunner.setupNodeRedisCluster()) as RedisClusterType
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('LATENCY without samples', async () => {
    assert.deepStrictEqual(await client.latencyLatest(), [])
    assert.deepStrictEqual(await client.latencyHistory('command'), [])
    assert.strictEqual(await client.latencyReset(), 0)
    assert.match(await client.latencyDoctor(), /^I'm sorry, Dave/)
    await assert.rejects(client.latencyGraph('command'), {
      message: "ERR No samples available for event 'command'",
    })
  })

  // In a transaction: another suite's CONFIG RESETSTAT cannot come between.
  test('LATENCY HISTOGRAM (#916)', async () => {
    const node = await connectToNodeRedisSlotOwner(client, randomKey())
    try {
      const [, histograms] = await node
        .multi()
        .ping()
        .latencyHistogram('ping', 'nosuch')
        .exec()
      const { ping, ...rest } = histograms as unknown as Record<
        string,
        { calls: number; histogram_usec: Record<string, number> }
      >
      assert.deepStrictEqual(rest, {})
      assert.ok(ping.calls >= 1)
      assert.strictEqual(
        Math.max(...Object.values(ping.histogram_usec)),
        ping.calls,
      )
    } finally {
      await node.close()
    }
  })

  test('LOLWUT', async () => {
    // No server has art 7: a real 8.0 has an art 8 from 8.0.2 on.
    // node-redis 6 has it under its upper-case name only.
    assert.match(await client.LOLWUT(7), /ver\. ?\d+\.\d+\.\d+\n$/)
  })
})

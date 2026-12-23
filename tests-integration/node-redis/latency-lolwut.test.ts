import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import type { RedisClusterType } from 'redis'
import { TestRunner } from '../test-config'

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

  test('LOLWUT', async () => {
    // No server has art 7: a real 8.0 has an art 8 from 8.0.2 on.
    // node-redis 6 has it under its upper-case name only.
    assert.match(await client.LOLWUT(7), /ver\. ?\d+\.\d+\.\d+\n$/)
  })
})

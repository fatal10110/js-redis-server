import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import type { Cluster } from 'ioredis'
import { TestRunner } from '../test-config'
import { connectToSlotOwner, randomKey } from '../utils'

const testRunner = new TestRunner()

// LATENCY (#337) and LOLWUT (#338) through ioredis' typed methods. The exact
// replies are in tests-integration/compatibility/latency-lolwut.test.ts.
describe(`LATENCY and LOLWUT Integration (${testRunner.getBackendName()})`, () => {
  let client: Cluster | undefined

  before(async () => {
    client = await testRunner.setupIoredisCluster()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('LATENCY without samples', async () => {
    assert.deepStrictEqual(await client!.latency('LATEST'), [])
    assert.deepStrictEqual(await client!.latency('HISTORY', 'command'), [])
    assert.strictEqual(await client!.latency('RESET'), 0)
    assert.match(await client!.latency('DOCTOR'), /^I'm sorry, Dave/)
    await assert.rejects(client!.latency('GRAPH', 'command'), {
      message: "ERR No samples available for event 'command'",
    })
  })

  // In a transaction: another suite's CONFIG RESETSTAT cannot come between.
  test('LATENCY HISTOGRAM (#916)', async () => {
    const node = await connectToSlotOwner(client!, randomKey())
    try {
      const replies = await node
        .multi()
        .ping()
        .latency('HISTOGRAM', 'ping', 'nosuch')
        .exec()
      const [error, reply] = replies![1]
      assert.strictEqual(error, null)
      const [name, [callsField, calls, bucketsField, buckets], ...rest] =
        reply as [string, [string, number, string, number[]]]
      assert.deepStrictEqual(
        [name, callsField, bucketsField, rest],
        ['ping', 'calls', 'histogram_usec', []],
      )
      assert.ok(calls >= 1)
      assert.strictEqual(buckets.at(-1), calls)
    } finally {
      node.disconnect()
    }
  })

  test('LOLWUT', async () => {
    // No server has art 7: a real 8.0 has an art 8 from 8.0.2 on.
    assert.match(await client!.lolwut('VERSION', 7), /ver\. ?\d+\.\d+\.\d+\n$/)
  })
})

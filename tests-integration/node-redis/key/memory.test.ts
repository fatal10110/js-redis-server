import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import type { RedisClusterType } from 'redis'
import { TestRunner } from '../../test-config'
import { randomKey } from '../../utils'

const testRunner = new TestRunner()

// MEMORY USAGE through node-redis' typed method (#336). The exact replies are
// in tests-integration/compatibility/memory-command.test.ts.
describe(`MEMORY Integration (node-redis, ${testRunner.getBackendName()})`, () => {
  let client: RedisClusterType

  before(async () => {
    client = (await testRunner.setupNodeRedisCluster()) as RedisClusterType
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('USAGE is routed by its key', async () => {
    // Untagged keys: they land on different nodes.
    for (let i = 0; i < 6; i++) {
      const key = `memory:${randomKey()}`
      await client.set(key, 'v'.repeat(1000))
      const bytes = await client.memoryUsage(key, { SAMPLES: 1 })
      assert.ok(bytes !== null && bytes >= 1000, String(bytes))
    }
    assert.strictEqual(await client.memoryUsage(`memory:${randomKey()}`), null)
  })
})

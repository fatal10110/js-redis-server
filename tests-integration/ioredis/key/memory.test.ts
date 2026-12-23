import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import type { Cluster } from 'ioredis'
import { TestRunner } from '../../test-config'
import { randomKey } from '../../utils'

const testRunner = new TestRunner()

// MEMORY USAGE through ioredis' typed method (#336). The exact replies are in
// tests-integration/compatibility/memory-command.test.ts.
describe(`MEMORY Integration (${testRunner.getBackendName()})`, () => {
  let client: Cluster | undefined

  before(async () => {
    client = await testRunner.setupIoredisCluster()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('USAGE is routed by its key', async () => {
    // Untagged keys: they land on different nodes.
    for (let i = 0; i < 6; i++) {
      const key = `memory:${randomKey()}`
      await client!.set(key, 'v'.repeat(1000))
      const bytes = await client!.memory('USAGE', key)
      assert.ok(bytes !== null && bytes >= 1000, String(bytes))
    }
    assert.strictEqual(
      await client!.memory('USAGE', `memory:${randomKey()}`),
      null,
    )
  })
})

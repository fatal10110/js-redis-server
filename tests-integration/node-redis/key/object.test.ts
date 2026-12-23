import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import type { RedisClusterType } from 'redis'
import { TestRunner } from '../../test-config'
import { randomKey } from '../../utils'

const testRunner = new TestRunner()

// OBJECT through node-redis' typed methods (#117). The per-version encodings
// are in tests-integration/compatibility/object-encoding.test.ts.
describe(`OBJECT Integration (node-redis, ${testRunner.getBackendName()})`, () => {
  let client: RedisClusterType

  before(async () => {
    client = (await testRunner.setupNodeRedisCluster()) as RedisClusterType
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('is routed by its key and reports the encoding', async () => {
    // Untagged keys: they land on different nodes.
    for (let i = 0; i < 6; i++) {
      const key = `object:${randomKey()}`
      await client.set(key, '12')
      assert.strictEqual(await client.objectEncoding(key), 'int')
      await client.setRange(key, 0, '3')
      assert.strictEqual(await client.objectEncoding(key), 'raw')
      assert.strictEqual(await client.objectRefCount(key), 1)
      assert.strictEqual(typeof (await client.objectIdleTime(key)), 'number')
    }
  })

  test('a missing key is null', async () => {
    const key = `object:${randomKey()}`
    assert.strictEqual(await client.objectEncoding(key), null)
    assert.strictEqual(await client.objectFreq(key), null)
  })
})

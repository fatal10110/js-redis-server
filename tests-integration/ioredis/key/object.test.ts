import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import type { Cluster } from 'ioredis'
import { TestRunner } from '../../test-config'
import { randomKey } from '../../utils'

const testRunner = new TestRunner()

// OBJECT through ioredis' typed method (#117). The per-version encodings are
// in tests-integration/compatibility/object-encoding.test.ts.
describe(`OBJECT Integration (${testRunner.getBackendName()})`, () => {
  let client: Cluster | undefined

  before(async () => {
    client = await testRunner.setupIoredisCluster()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('is routed by its key and reports the encoding', async () => {
    // Untagged keys: they land on different nodes.
    for (let i = 0; i < 6; i++) {
      const key = `object:${randomKey()}`
      await client!.set(key, '12')
      assert.strictEqual(await client!.object('ENCODING', key), 'int')
      await client!.append(key, '3')
      assert.strictEqual(await client!.object('ENCODING', key), 'raw')
      assert.strictEqual(await client!.object('REFCOUNT', key), 1)
      assert.strictEqual(
        typeof (await client!.object('IDLETIME', key)),
        'number',
      )
    }
  })

  test('a missing key is null', async () => {
    const key = `object:${randomKey()}`
    assert.strictEqual(await client!.object('ENCODING', key), null)
    assert.strictEqual(await client!.object('FREQ', key), null)
  })
})

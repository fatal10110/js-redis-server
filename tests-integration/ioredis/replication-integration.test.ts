import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { Redis } from 'ioredis'
import { TestRunner } from '../test-config'

const testRunner = new TestRunner()

// Never REPLICAOF with an address: a real server would become a replica.
describe(`Replication commands (ioredis, ${testRunner.getBackendName()})`, () => {
  let client: Redis

  before(async () => {
    client = await testRunner.setupIoredisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('a standalone server is a master without replicas', async () => {
    const [role, offset, replicas] = await client.role()
    assert.strictEqual(role, 'master')
    assert.strictEqual(typeof offset, 'number')
    assert.deepStrictEqual(replicas, [])

    assert.strictEqual(await client.wait(0, 0), 0)
    assert.strictEqual(await client.wait(1, 10), 0)
    assert.strictEqual(await client.replicaof('NO', 'ONE'), 'OK')
    await assert.rejects(() => client.failover(), {
      message: 'ERR FAILOVER requires connected replicas.',
    })
  })
})

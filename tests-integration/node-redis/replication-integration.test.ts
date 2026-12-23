import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { RedisClientType } from 'redis'
import { TestRunner } from '../test-config'

const testRunner = new TestRunner()

describe(`Replication commands (node-redis, ${testRunner.getBackendName()})`, () => {
  let client: RedisClientType

  before(async () => {
    client = await testRunner.setupNodeRedisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('a standalone server is a master without replicas', async () => {
    const role = await client.role()
    assert.strictEqual(role.role, 'master')
    assert.deepStrictEqual('replicas' in role && role.replicas, [])

    assert.strictEqual(await client.wait(0, 0), 0)
    assert.strictEqual(await client.wait(1, 10), 0)
  })
})

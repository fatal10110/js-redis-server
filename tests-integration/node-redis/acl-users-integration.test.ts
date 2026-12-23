import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { RedisClientType } from 'redis'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'

const testRunner = new TestRunner()

describe(`ACL users with node-redis (${testRunner.getBackendName()})`, () => {
  let client: RedisClientType
  const user = `user-${randomKey()}`

  before(async () => {
    client = (await testRunner.setupNodeRedisStandalone()) as RedisClientType
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('create, read, list and delete a user', async () => {
    assert.strictEqual(await client.aclGetUser(user), null)
    assert.strictEqual(
      await client.aclSetUser(user, ['on', 'nopass', '~k:*', '+@read']),
      'OK',
    )
    assert.deepEqual(await client.aclGetUser(user), {
      flags: ['on', 'nopass', 'sanitize-payload'],
      passwords: [],
      commands: '-@all +@read',
      keys: '~k:*',
      channels: '',
      selectors: [],
    })
    assert.ok((await client.aclUsers()).includes(user))
    assert.ok(
      (await client.aclList()).includes(
        `user ${user} on nopass sanitize-payload ~k:* resetchannels -@all +@read`,
      ),
    )
    assert.strictEqual(await client.aclDryRun(user, ['GET', 'k:1']), 'OK')
    assert.strictEqual(await client.aclWhoAmI(), 'default')
    assert.strictEqual(await client.aclDelUser(user), 1)
    assert.strictEqual(await client.aclGetUser(user), null)
  })
})

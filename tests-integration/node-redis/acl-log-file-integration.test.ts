import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { RedisClientType } from 'redis'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'

const testRunner = new TestRunner()

describe(`ACL CAT, GENPASS, LOG, SAVE, LOAD with node-redis (${testRunner.getBackendName()})`, () => {
  let client: RedisClientType

  before(async () => {
    client = (await testRunner.setupNodeRedisStandalone()) as RedisClientType
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('categories, a password and the ACL file commands', async () => {
    assert.ok((await client.aclCat()).includes('hyperloglog'))
    assert.ok((await client.aclCat('geo')).includes('geoadd'))
    assert.match(await client.aclGenPass(), /^[0-9a-f]{64}$/)
    assert.match(await client.aclGenPass(5), /^[0-9a-f]{2}$/)
    await assert.rejects(client.aclSave(), /not configured to use an ACL file/)
    await assert.rejects(client.aclLoad(), /not configured to use an ACL file/)
  })

  test('aclLog lists a failed login', async () => {
    const username = `user-${randomKey()}`
    await assert.rejects(client.auth({ username, password: 'x' }), /WRONGPASS/)
    const entry = (await client.aclLog(128)).find(
      logged => logged.username === username,
    )
    assert.ok(entry)
    assert.strictEqual(entry.count, 1)
    assert.strictEqual(entry.reason, 'auth')
    assert.strictEqual(entry.context, 'toplevel')
    assert.strictEqual(entry.object, 'AUTH')
    assert.strictEqual(typeof entry['age-seconds'], 'number')
  })
})

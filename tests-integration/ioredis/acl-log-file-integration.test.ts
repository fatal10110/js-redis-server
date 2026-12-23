import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { Redis } from 'ioredis'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'

const testRunner = new TestRunner()

describe(`ACL CAT, GENPASS, LOG, SAVE, LOAD with ioredis (${testRunner.getBackendName()})`, () => {
  let redis: Redis

  before(async () => {
    redis = await testRunner.setupIoredisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('categories, a password and the ACL file commands', async () => {
    assert.ok((await redis.acl('CAT')).includes('hyperloglog'))
    assert.ok((await redis.acl('CAT', 'geo')).includes('geoadd'))
    assert.match(await redis.acl('GENPASS'), /^[0-9a-f]{64}$/)
    assert.match(await redis.acl('GENPASS', 5), /^[0-9a-f]{2}$/)
    await assert.rejects(redis.acl('SAVE'), /not configured to use an ACL file/)
    await assert.rejects(redis.acl('LOAD'), /not configured to use an ACL file/)
  })

  test('ACL LOG lists a failed login', async () => {
    const user = `user-${randomKey()}`
    await assert.rejects(redis.auth(user, 'x'), /WRONGPASS/)
    const entries = (await redis.acl('LOG', 128)) as unknown as unknown[][]
    const entry = entries.find(fields => fields[9] === user)
    assert.deepStrictEqual(entry?.slice(0, 8), [
      'count',
      1,
      'reason',
      'auth',
      'context',
      'toplevel',
      'object',
      'auth',
    ])
  })
})

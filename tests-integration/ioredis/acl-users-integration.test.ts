import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { Redis } from 'ioredis'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'

const testRunner = new TestRunner()

describe(`ACL users with ioredis (${testRunner.getBackendName()})`, () => {
  let redis: Redis
  const user = `user-${randomKey()}`

  before(async () => {
    redis = await testRunner.setupIoredisStandalone()
  })

  after(async () => {
    await redis.auth('default', 'any')
    await redis.acl('DELUSER', user)
    await testRunner.cleanup()
  })

  test('create a user, log in as it and be refused', async () => {
    const key = `mine:${randomKey()}`
    assert.strictEqual(
      // prettier-ignore
      await redis.acl('SETUSER', user, 'on', '>pw', '~mine:*', '+set', '+get', '+del'),
      'OK',
    )
    assert.ok((await redis.acl('USERS')).includes(user))
    const listed = (await redis.acl('LIST')) as string[]
    assert.ok(listed.some(line => line.startsWith(`user ${user} on `)))
    assert.strictEqual(
      await redis.acl('DRYRUN', user, 'PING'),
      `User ${user} has no permissions to run the 'ping' command`,
    )

    await assert.rejects(redis.auth(user, 'no'), /^ReplyError: WRONGPASS /)
    assert.strictEqual(await redis.auth(user, 'pw'), 'OK')
    assert.strictEqual(await redis.set(key, '1'), 'OK')
    assert.strictEqual(await redis.del(key), 1)
    await assert.rejects(
      redis.get('other'),
      /^ReplyError: NOPERM No permissions to access a key$/,
    )
    await assert.rejects(
      redis.ping(),
      new RegExp(
        `^ReplyError: NOPERM User ${user} has no permissions to run the 'ping' command$`,
      ),
    )
  })
})

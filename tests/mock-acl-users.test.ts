import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { createRedisMock } from '../src'
import { connectLineClient } from './tcp-line-client'

// The default user and `mock.reset()`: what the shared real server of
// tests-integration/compatibility/acl-users.test.ts must be spared (#342).
// The replies were probed on redis-server 6.2.14 - 8.0.0 and valkey-server
// 8.0.0, 9.0.0.

const NOAUTH = '-NOAUTH Authentication required.\r\n'
const OK = '+OK\r\n'

describe('ACL users of the mock', () => {
  const cleanups: (() => unknown)[] = []

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
  })

  async function start(options: { requirepass?: string } = {}) {
    const mock = await createRedisMock(options)
    cleanups.push(() => mock.close())
    const connect = async () => {
      const client = await connectLineClient(mock.port)
      cleanups.push(() => client.close())
      return client.send
    }
    return { mock, connect }
  }

  test('requirepass is the password of the default user', async () => {
    const { connect } = await start({ requirepass: 'pw' })
    const admin = await connect()
    assert.strictEqual(await admin('PING'), NOAUTH)
    assert.strictEqual(await admin('AUTH', 'pw'), OK)

    // The rule changes who gets in, not what CONFIG GET reports.
    assert.strictEqual(
      await admin('ACL', 'SETUSER', 'default', '>second', '<pw'),
      OK,
    )
    const next = await connect()
    assert.match(await next('AUTH', 'pw'), /^-WRONGPASS /)
    assert.strictEqual(await next('AUTH', 'second'), OK)

    assert.strictEqual(await admin('CONFIG', 'SET', 'requirepass', 'third'), OK)
    assert.match(await next('AUTH', 'second'), /^-WRONGPASS /)
    assert.strictEqual(await next('AUTH', 'default', 'third'), OK)

    assert.strictEqual(await admin('ACL', 'SETUSER', 'default', 'nopass'), OK)
    const free = await connect()
    assert.strictEqual(await free('PING'), '+PONG\r\n')
    assert.match(
      await free('AUTH', 'x'),
      /^-ERR AUTH <password> called without/,
    )
  })

  test('new connections must log in once the default user is off', async () => {
    const { connect } = await start()
    const admin = await connect()
    await admin('ACL', 'SETUSER', 'alice', 'on', '>pw', '+ping')
    await admin('ACL', 'SETUSER', 'default', 'off')
    assert.strictEqual(await admin('PING'), '+PONG\r\n')

    const next = await connect()
    assert.strictEqual(await next('PING'), NOAUTH)
    assert.match(await next('AUTH', 'default', 'x'), /^-WRONGPASS /)
    assert.strictEqual(await next('AUTH', 'alice', 'pw'), OK)
    assert.strictEqual(await next('PING'), '+PONG\r\n')
  })

  test('mock.reset() removes the users and restores the default one', async () => {
    const { mock, connect } = await start()
    const admin = await connect()
    await admin('ACL', 'SETUSER', 'alice', 'on', '>pw', '+@all', '~*')
    await admin('ACL', 'SETUSER', 'default', '>pw', '-get')

    await mock.reset()
    const next = await connect()
    assert.strictEqual(await next('GET', 'none'), '$-1\r\n')
    assert.match(await next('AUTH', 'alice', 'pw'), /^-WRONGPASS /)
  })
})

import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { createRedisMock } from '../src'
import { connectLineClient } from './tcp-line-client'

// What the shared real server of
// tests-integration/compatibility/acl-leftovers.test.ts must be spared (#866).
// Probed on redis-server 7.4.4 and valkey-server 8.0.0.

const OK = '+OK\r\n'

describe('ACL counters and acl-pubsub-default of the mock', () => {
  const cleanups: (() => unknown)[] = []

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
  })

  async function start() {
    const mock = await createRedisMock({ compatibility: 'redis-7.4' })
    cleanups.push(() => mock.close())
    const connect = async () => {
      const client = await connectLineClient(mock.port)
      cleanups.push(() => client.close())
      return client.send
    }
    return { mock, connect }
  }

  test('a refusal counts without a log, and ACL LOG RESET keeps the count', async () => {
    const { connect } = await start()
    const send = await connect()
    assert.strictEqual(await send('CONFIG', 'SET', 'acllog-max-len', '0'), OK)
    await send('AUTH', 'nobody', 'x')
    assert.strictEqual(await send('ACL', 'LOG'), '*0\r\n')
    assert.strictEqual(await send('ACL', 'LOG', 'RESET'), OK)
    assert.match(await send('INFO', 'stats'), /\nacl_access_denied_auth:1\r/)
  })

  test('mock.reset() puts both back', async () => {
    const { mock, connect } = await start()
    const send = await connect()
    await send('AUTH', 'nobody', 'x')
    await send('CONFIG', 'SET', 'acl-pubsub-default', 'allchannels')
    await mock.reset()
    const next = await connect()
    assert.match(await next('INFO', 'stats'), /\nacl_access_denied_auth:0\r/)
    assert.match(
      await next('CONFIG', 'GET', 'acl-pubsub-default'),
      /\r\nresetchannels\r\n$/,
    )
    await next('ACL', 'SETUSER', 'alice')
    assert.match(await next('ACL', 'LIST'), /user alice .* resetchannels /)
  })
})

import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { createRedisMock, createRedisServer } from '../src'
import { connectLineClient } from './tcp-line-client'

// The `requirepass` option of the public API (#719, #725). What a password
// does on the wire is pinned by tests-integration/raw-tcp.

const NOAUTH = '-NOAUTH Authentication required.\r\n'

describe('requirepass option', () => {
  const cleanups: (() => unknown)[] = []

  afterEach(async () => {
    for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
  })

  async function connect(port: number) {
    const client = await connectLineClient(port)
    cleanups.push(() => client.close())
    return client.send
  }

  test('createRedisServer starts a password-protected server', async () => {
    const server = await createRedisServer({ requirepass: 'pw' })
    cleanups.push(() => server.close())
    const send = await connect(server.port)

    assert.strictEqual(await send('PING'), NOAUTH)
    assert.match(await send('AUTH', 'nope'), /^-WRONGPASS /)
    assert.strictEqual(await send('AUTH', 'pw'), '+OK\r\n')
    assert.strictEqual(await send('PING'), '+PONG\r\n')
  })

  test('every node of a cluster gets the password', async () => {
    const cluster = await createRedisServer({
      cluster: { masters: 2, replicas: 1 },
      requirepass: 'pw',
    })
    cleanups.push(() => cluster.close())

    assert.strictEqual(cluster.nodes.length, 4)
    for (const node of cluster.nodes) {
      const send = await connect(node.port)
      assert.strictEqual(await send('PING'), NOAUTH, node.id)
      assert.strictEqual(await send('AUTH', 'pw'), '+OK\r\n', node.id)
    }
  })

  test('mock.reset() puts it back to the option', async () => {
    const mock = await createRedisMock({ requirepass: 'pw' })
    cleanups.push(() => mock.close())
    const admin = await connect(mock.port)
    await admin('AUTH', 'pw')
    await admin('CONFIG', 'SET', 'requirepass', '')
    assert.strictEqual(await (await connect(mock.port))('PING'), '+PONG\r\n')

    await mock.reset()
    const send = await connect(mock.port)
    assert.strictEqual(await send('PING'), NOAUTH)
    assert.strictEqual(await send('AUTH', 'pw'), '+OK\r\n')
  })

  test('mock.reset() drops a password set since', async () => {
    const mock = await createRedisMock({ cluster: { masters: 1 } })
    cleanups.push(() => mock.close())
    await (
      await connect(mock.port)
    )('CONFIG', 'SET', 'requirepass', 'pw')
    assert.strictEqual(await (await connect(mock.port))('PING'), NOAUTH)

    await mock.reset()
    assert.strictEqual(await (await connect(mock.port))('PING'), '+PONG\r\n')
  })
})

import { test, describe, afterEach } from 'node:test'
import assert from 'node:assert'
import {
  createNodeRedisMock,
  type NodeRedisMockClient,
} from '../../src/client-mocks/node-redis-mock'

// #709: node-redis encodes a command when it writes it, and from then on the
// caller's Buffers are its own again. Each expectation was observed through
// real node-redis against Redis 8.0.0.

describe('node-redis mock: argument Buffers', () => {
  let client: NodeRedisMockClient | undefined

  afterEach(async () => {
    await client?.quit()
    client = undefined
  })

  async function makeClient(): Promise<NodeRedisMockClient> {
    client = (await createNodeRedisMock()) as NodeRedisMockClient
    return client
  }

  test('a Buffer changed after the reply does not change the store', async () => {
    const c = await makeClient()
    const buf = Buffer.from('original')
    await c.rPush('l', buf)
    await c.sAdd('s', buf)
    await c.hSet('h', buf, buf)
    await c.sendCommand(['ZADD', 'z', '1', buf])
    await c.sendCommand(['XADD', 'x', '1-1', buf, buf])
    buf.fill('X')

    assert.deepStrictEqual(await c.lRange('l', 0, -1), ['original'])
    assert.deepStrictEqual(await c.sMembers('s'), ['original'])
    assert.deepStrictEqual(
      { ...(await c.hGetAll('h')) },
      { original: 'original' },
    )
    assert.strictEqual(await c.sendCommand(['HEXISTS', 'h', 'original']), 1)
    assert.deepStrictEqual(await c.sendCommand(['ZRANGE', 'z', '0', '-1']), [
      'original',
    ])
    assert.deepStrictEqual(await c.sendCommand(['XRANGE', 'x', '-', '+']), [
      ['1-1', ['original', 'original']],
    ])
  })

  test('a Buffer changed after exec() does not change the store', async () => {
    const c = await makeClient()
    const buf = Buffer.from('original')
    await c.multi().rPush('l', buf).exec()
    buf.fill('X')
    assert.deepStrictEqual(await c.lRange('l', 0, -1), ['original'])
  })

  test('a Buffer changed before the command is written is sent changed', async () => {
    const c = await makeClient()
    const buf = Buffer.from('original')
    const pending = c.rPush('l', buf)
    buf.fill('X')
    await pending
    assert.deepStrictEqual(await c.lRange('l', 0, -1), ['XXXXXXXX'])

    const queued = Buffer.from('original')
    const multi = c.multi().rPush('m', queued)
    queued.fill('X')
    await multi.exec()
    assert.deepStrictEqual(await c.lRange('m', 0, -1), ['XXXXXXXX'])
  })
})

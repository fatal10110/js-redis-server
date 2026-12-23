import { afterEach, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { SocketClosedUnexpectedlyError } from 'redis'
import {
  createInMemoryRedis,
  createNodeRedisMock,
  type InMemoryRedis,
  type InMemoryRedisClient,
} from '../src'

const CLOSED = { name: 'Error', message: 'InMemoryRedisClient is closed' }

/**
 * The front ends without a wire: what a client marked for closing still gets
 * (#731, #760). The bytes are in tests-integration/raw-tcp/
 * client-close-reply.test.ts.
 */
describe('client marked for closing, without a wire', () => {
  let instance: InMemoryRedis
  let client: InMemoryRedisClient
  let other: InMemoryRedisClient
  let id: string

  beforeEach(async () => {
    instance = await createInMemoryRedis()
    client = instance.connect()
    other = instance.connect()
    id = String(await client.command('CLIENT', 'ID'))
  })

  afterEach(() => {
    client.close()
    other.close()
    instance.close()
  })

  test('EXEC cut short by a CLIENT KILL of itself rejects, its queue has run', async () => {
    await client.command('MULTI')
    await client.command('CLIENT', 'KILL', 'ID', id, 'SKIPME', 'no')
    await client.command('SET', 'k', 'v')
    await assert.rejects(client.command('EXEC'), CLOSED)
    await assert.rejects(client.command('PING'), CLOSED)
    assert.strictEqual(await other.command('GET', 'k'), 'v')
  })

  const closers = [
    ['QUIT', () => ['QUIT']],
    [
      'CLIENT KILL of itself',
      () => ['CLIENT', 'KILL', 'ID', id, 'SKIPME', 'no'],
    ],
  ] as const

  for (const [name, closer] of closers) {
    test(`${name} without a reply leaves the client open, ignoring commands`, async () => {
      await client.command('CLIENT', 'REPLY', 'OFF')
      const [command, ...args] = closer()
      assert.strictEqual(await client.command(command, ...args), undefined)
      assert.strictEqual(await client.command('SET', 'k', 'v'), undefined)
      assert.strictEqual(await other.command('EXISTS', 'k'), 0)

      assert.strictEqual(await other.command('CLIENT', 'KILL', 'ID', id), 1)
      await assert.rejects(client.command('PING'), CLOSED)
    })
  }

  test('SHUTDOWN, which never answers, closes under CLIENT REPLY OFF too', async () => {
    await client.command('CLIENT', 'REPLY', 'OFF')
    assert.strictEqual(await client.command('SHUTDOWN', 'NOSAVE'), undefined)
    await assert.rejects(client.command('PING'), CLOSED)
  })

  test('the node-redis mock ends its session after a CLIENT KILL of itself', async () => {
    const mock = await createNodeRedisMock()
    mock.on('error', () => undefined)
    try {
      const self = String(await mock.sendCommand(['CLIENT', 'ID']))
      assert.strictEqual(
        await mock.sendCommand(['CLIENT', 'KILL', 'ID', self, 'SKIPME', 'no']),
        1,
      )
      await assert.rejects(
        mock.sendCommand(['PING']),
        SocketClosedUnexpectedlyError,
      )
    } finally {
      mock.destroy()
    }
  })

  for (const api of ['multi()', 'sendCommand()']) {
    test(`the node-redis mock rejects an EXEC cut short by a CLIENT KILL of itself, through ${api}`, async () => {
      const mock = await createNodeRedisMock()
      mock.on('error', () => undefined)
      try {
        const self = String(await mock.sendCommand(['CLIENT', 'ID']))
        const kill = ['CLIENT', 'KILL', 'ID', self, 'SKIPME', 'no']
        let exec: Promise<unknown>
        if (api === 'multi()') {
          exec = mock.multi().ping().addCommand(kill).ping().exec()
        } else {
          await mock.sendCommand(['MULTI'])
          await mock.sendCommand(kill)
          await mock.sendCommand(['PING'])
          exec = mock.sendCommand(['EXEC'])
        }
        await assert.rejects(exec, SocketClosedUnexpectedlyError)
      } finally {
        mock.destroy()
      }
    })
  }
})

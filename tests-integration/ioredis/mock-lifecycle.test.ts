import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import type { EventEmitter } from 'node:events'
import { Redis } from 'ioredis'
import {
  createRedisMock,
  type CreateRedisMockOptions,
  type RedisMock,
} from '../../src/mock'

// ioredis' reconnect logic against `mock.disconnectClients()` and
// `mock.restart()` (#723).

const breaks = {
  'disconnectClients()': (mock: RedisMock) => mock.disconnectClients(),
  'restart()': (mock: RedisMock) => mock.restart(),
}

/** `events.once()` would reject on the client's `error` event. */
function nextEvent(client: EventEmitter, event: string): Promise<unknown[]> {
  return new Promise(resolve =>
    client.once(event, (...args: unknown[]) => resolve(args)),
  )
}

async function startMock(
  t: TestContext,
  options?: CreateRedisMockOptions,
): Promise<RedisMock> {
  const mock = await createRedisMock(options)
  t.after(() => mock.close())
  return mock
}

async function connectClient(t: TestContext, mock: RedisMock): Promise<Redis> {
  const client = new Redis(mock.url, { lazyConnect: true })
  client.on('error', () => {})
  t.after(() => client.disconnect())
  await client.connect()
  return client
}

for (const [name, breakConnections] of Object.entries(breaks)) {
  describe(`ioredis after mock.${name}`, { timeout: 20_000 }, () => {
    test('reconnects and reads the data back', async t => {
      const mock = await startMock(t)
      const client = await connectClient(t, mock)
      await client.set('key', 'v')

      const reconnecting = nextEvent(client, 'reconnecting')
      const ready = nextEvent(client, 'ready')
      await breakConnections(mock)
      await reconnecting
      await ready
      assert.strictEqual(await client.get('key'), 'v')
    })

    test('subscribes again', async t => {
      const mock = await startMock(t)
      const subscriber = await connectClient(t, mock)
      const publisher = await connectClient(t, mock)
      await subscriber.subscribe('news')

      const ready = [subscriber, publisher].map(client =>
        nextEvent(client, 'ready'),
      )
      await breakConnections(mock)
      await Promise.all(ready)
      const message = nextEvent(subscriber, 'message')
      while ((await publisher.publish('news', 'hello')) === 0) {
        await new Promise(resolve => setTimeout(resolve, 5))
      }
      assert.deepStrictEqual(await message, ['news', 'hello'])
    })

    test('a cluster client reaches every node again', async t => {
      const mock = await startMock(t, { cluster: { masters: 3 } })
      const cluster = new Redis.Cluster(mock.addresses(), {
        lazyConnect: true,
        slotsRefreshTimeout: 10_000,
      })
      cluster.on('error', () => {})
      t.after(() => cluster.disconnect())
      await cluster.connect()
      const keys = ['a', 'b', 'c', 'd', 'e', 'f']
      for (const key of keys) await cluster.set(key, key)

      await breakConnections(mock)
      for (const key of keys) {
        assert.strictEqual(await cluster.get(key), key)
      }
    })
  })
}

test('ioredis loads a script again after mock.restart()', async t => {
  const mock = await startMock(t)
  const client = await connectClient(t, mock)
  const sha = (await client.script('LOAD', 'return 1')) as string
  assert.strictEqual(await client.evalsha(sha, 0), 1)

  const ready = nextEvent(client, 'ready')
  await mock.restart()
  await ready
  await assert.rejects(client.evalsha(sha, 0), {
    message: 'NOSCRIPT No matching script. Please use EVAL.',
  })
})

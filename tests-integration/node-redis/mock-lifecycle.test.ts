import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import type { EventEmitter } from 'node:events'
import { createClient, createCluster, type RedisClientType } from 'redis'
import {
  createRedisMock,
  type CreateRedisMockOptions,
  type RedisMock,
} from '../../src/mock'

// node-redis' reconnect logic against `mock.disconnectClients()` and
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

async function connectClient(
  t: TestContext,
  mock: RedisMock,
): Promise<RedisClientType> {
  const client = createClient({ url: mock.url }) as RedisClientType
  client.on('error', () => {})
  t.after(() => client.destroy())
  await client.connect()
  return client
}

for (const [name, breakConnections] of Object.entries(breaks)) {
  describe(`node-redis after mock.${name}`, { timeout: 20_000 }, () => {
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
      const received: string[] = []
      await subscriber.subscribe('news', message => received.push(message))

      const ready = [subscriber, publisher].map(client =>
        nextEvent(client, 'ready'),
      )
      await breakConnections(mock)
      await Promise.all(ready)
      while ((await publisher.publish('news', 'hello')) === 0) {
        await new Promise(resolve => setTimeout(resolve, 5))
      }
      // A reply on the same connection follows the message.
      await subscriber.ping()
      assert.deepStrictEqual(received, ['hello'])
    })

    test('a cluster client reaches every node again', async t => {
      const mock = await startMock(t, { cluster: { masters: 3 } })
      const cluster = createCluster({
        rootNodes: mock.addresses().map(({ host, port }) => ({
          url: `redis://${host}:${port}`,
        })),
      })
      cluster.on('error', () => {})
      t.after(() => cluster.destroy())
      await cluster.connect()
      const keys = ['a', 'b', 'c', 'd', 'e', 'f']
      for (const key of keys) await cluster.set(key, key)

      const clients = await Promise.all(
        cluster.masters.map(master => cluster.nodeClient(master)),
      )
      const ready = clients.map(client => nextEvent(client, 'ready'))
      await breakConnections(mock)
      await Promise.all(ready)
      for (const key of keys) {
        assert.strictEqual(await cluster.get(key), key)
      }
    })
  })
}

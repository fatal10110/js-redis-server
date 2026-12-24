import { afterEach, beforeEach, describe, mock, test } from 'node:test'
import assert from 'node:assert'
import { once } from 'node:events'
import type { Cluster, Redis } from 'ioredis'
import { createIoredisMock, MockClock } from '../../src/index'
import { RedisServerState } from '../../src/state'

// #936: connect() after the last client closed opens the in-memory server
// again. A real server expires keys whether or not a client is connected
// (`expired_keys` of INFO stats, redis 6.2 to 8.0 and valkey 8.0 and 9.0).

type Client = Redis | Cluster

const TIMEOUT = { timeout: 10_000 }

const KINDS: Record<string, (clock?: MockClock) => Promise<Client>> = {
  standalone: clock => createIoredisMock({ clock }),
  cluster: async clock => {
    const cluster = await createIoredisMock({
      clock,
      cluster: { masters: 2, replicas: 1 },
    })
    // ioredis lists the nodes once it has read the slots.
    await once(cluster, 'ready')
    return cluster
  },
}

const CLOSES: Record<string, (client: Client) => Promise<unknown>> = {
  quit: async client => {
    const ended = once(client, 'end')
    await client.quit()
    await ended
  },
  disconnect: async client => {
    const ended = once(client, 'end')
    client.disconnect()
    await ended
  },
}

/** Every server state closed or reopened in the current test, and if it is open. */
const openStates = new Map<RedisServerState, boolean>()
const { close, reopen } = RedisServerState.prototype
mock.method(
  RedisServerState.prototype,
  'close',
  function (this: RedisServerState) {
    openStates.set(this, false)
    close.call(this)
  },
)
mock.method(
  RedisServerState.prototype,
  'reopen',
  function (this: RedisServerState) {
    openStates.set(this, true)
    reopen.call(this)
  },
)

function timerOf(state: RedisServerState): unknown {
  return (state as unknown as { activeExpiryTimer: unknown }).activeExpiryTimer
}

/** Until a teardown, which disconnect() does not wait for, is over. */
function settled(): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, 20))
}

async function assertServerClosed(nodes: number): Promise<void> {
  await settled()
  assert.strictEqual(openStates.size, nodes)
  for (const [state, open] of openStates) {
    assert.strictEqual(open, false)
    assert.strictEqual(timerOf(state), null)
  }
}

/** The keys the server has expired, on every master of a cluster. */
async function expiredKeys(client: Client): Promise<number> {
  const nodes = 'nodes' in client ? client.nodes('master') : [client]
  const infos = await Promise.all(nodes.map(node => node.info('stats')))
  return infos.reduce(
    (sum, info) => sum + Number(/expired_keys:(\d+)/.exec(info)![1]),
    0,
  )
}

for (const [kind, create] of Object.entries(KINDS)) {
  const nodes = kind === 'cluster' ? 4 : 1

  describe(`createIoredisMock — connected again (${kind})`, TIMEOUT, () => {
    let client: Client

    beforeEach(() => openStates.clear())
    afterEach(async () => {
      client.disconnect()
      await settled()
    })

    for (const [how, closeClient] of Object.entries(CLOSES)) {
      test(`the clock expires keys again after ${how}()`, async () => {
        const clock = new MockClock()
        client = await create(clock)
        await client.set('a', 'v', 'PX', 50)
        await closeClient(client)
        await client.connect()
        await client.set('b', 'v', 'PX', 50)
        await clock.advanceTime(1000)
        assert.strictEqual(await expiredKeys(client), 2)
      })

      test(`the timer expires keys again after ${how}()`, async () => {
        client = await create()
        await closeClient(client)
        await settled()
        await client.connect()
        await client.set('k', 'v', 'PX', 1)
        const deadline = Date.now() + 2000
        while ((await expiredKeys(client)) === 0 && Date.now() < deadline) {
          await settled()
        }
        assert.strictEqual(await expiredKeys(client), 1)
      })

      test(`${how}() after a connect() leaves no timer`, async () => {
        client = await create()
        await closeClient(client)
        await client.connect()
        assert.strictEqual(await client.set('k', 'v'), 'OK')
        await closeClient(client)
        await assertServerClosed(nodes)
      })
    }

    test('a duplicate opens the server again too', async () => {
      const clock = new MockClock()
      client = await create(clock)
      const duplicate = (client as Redis).duplicate() as Client
      await duplicate.set('k', 'v')
      await CLOSES.quit(client)
      await CLOSES.quit(duplicate)
      await duplicate.connect()
      await duplicate.set('k', 'w', 'PX', 50)
      await clock.advanceTime(1000)
      assert.strictEqual(await expiredKeys(duplicate), 1)
      await CLOSES.quit(duplicate)
      await assertServerClosed(nodes)
    })

    // It connects from its constructor, or with its first command when lazy.
    for (const lazyConnect of [false, true]) {
      test(`a duplicate of a closed client opens the server (lazyConnect: ${lazyConnect})`, async () => {
        const clock = new MockClock()
        client = await create(clock)
        await CLOSES.quit(client)
        await assertServerClosed(nodes)
        const duplicate =
          'nodes' in client
            ? client.duplicate([], { lazyConnect })
            : client.duplicate({ lazyConnect })
        await duplicate.set('k', 'v', 'PX', 50)
        await clock.advanceTime(1000)
        assert.strictEqual(await expiredKeys(duplicate), 1)
        await CLOSES.quit(duplicate)
        await assertServerClosed(nodes)
      })
    }
  })
}

describe(
  'createIoredisMock — connect() overtakes the teardown',
  TIMEOUT,
  () => {
    beforeEach(() => openStates.clear())

    test('a cluster client stays on an open server', async () => {
      const clock = new MockClock()
      const cluster = await KINDS.cluster(clock)
      cluster.disconnect()
      await cluster.connect()
      await settled()
      await cluster.set('k', 'v', 'PX', 50)
      await clock.advanceTime(1000)
      assert.strictEqual(await expiredKeys(cluster), 1)

      await CLOSES.disconnect(cluster)
      await assertServerClosed(4)
    })

    // As with a real server: the client still counts as connected.
    test('a standalone client refuses, and the server closes', async () => {
      const redis = await KINDS.standalone()
      await redis.ping()
      const ended = once(redis, 'end')
      redis.disconnect()
      await assert.rejects(redis.connect(), {
        message: 'Redis is already connecting/connected',
      })
      await ended
      await assertServerClosed(1)

      await redis.connect()
      assert.strictEqual(await redis.ping(), 'PONG')
      await CLOSES.quit(redis)
      await assertServerClosed(1)
    })

    test('a connect() that fails leaves the server closed', async () => {
      const cluster = await KINDS.cluster()
      const quit = cluster.quit()
      // ioredis asks the connections that are quitting for the slots.
      await assert.rejects(cluster.connect(), {
        message: 'None of startup nodes is available',
      })
      await quit
      await assertServerClosed(4)
    })

    test('disconnect() while it connects closes the server', async () => {
      const redis = await KINDS.standalone()
      await CLOSES.quit(redis)
      const connected = redis.connect()
      redis.disconnect()
      await assert.rejects(connected, { message: 'Connection is closed.' })
      await assertServerClosed(1)
    })
  },
)

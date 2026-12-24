import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { once } from 'node:events'
import {
  createInMemoryClient,
  createInMemoryRedis,
  createIoredisMock,
  createNodeRedisMock,
  MockClock,
} from '../src'

// The `clock` option of the socketless mocks (#877). A mock-only API: the
// expected values are the documented ones. No test here waits for real time to
// pass; a wait that does not follow the clock runs into the timeout of its test.

const HOUR = 3_600_000
const TIMEOUT = { timeout: 10_000 }
/** Keys on every master of a cluster of three. */
const KEYS = ['a', 'b', 'c', 'd', 'e', 'f']

/** What the tests need of a mock, whichever client it looks like. */
type Rig = {
  set(key: string, seconds: number): Promise<unknown>
  get(key: string): Promise<unknown>
  /** On a connection of its own. */
  blpop(key: string, seconds: number): Promise<unknown>
  /** The section of every master, one after the other. */
  info(section: string): Promise<string>
}

const cleanups: (() => unknown)[] = []

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
})

const BUILDERS: [name: string, build: (clock: MockClock) => Promise<Rig>][] = [
  [
    'createInMemoryClient',
    async clock => {
      const client = await createInMemoryClient({ clock })
      cleanups.push(() => client.close())
      return {
        set: (key, seconds) => client.command('SET', key, 'v', 'EX', seconds),
        get: key => client.command('GET', key),
        blpop: (key, seconds) => client.command('BLPOP', key, seconds),
        info: async section => String(await client.command('INFO', section)),
      }
    },
  ],
  [
    'createInMemoryRedis',
    async clock => {
      const redis = await createInMemoryRedis({ clock })
      cleanups.push(() => redis.close())
      const client = redis.connect()
      const blocked = redis.connect()
      return {
        set: (key, seconds) => client.command('SET', key, 'v', 'EX', seconds),
        get: key => client.command('GET', key),
        blpop: (key, seconds) => blocked.command('BLPOP', key, seconds),
        info: async section => String(await client.command('INFO', section)),
      }
    },
  ],
  [
    'createIoredisMock',
    async clock => {
      const client = await createIoredisMock({ clock })
      const blocked = client.duplicate()
      cleanups.push(() => Promise.all([client.quit(), blocked.quit()]))
      return {
        set: (key, seconds) => client.set(key, 'v', 'EX', seconds),
        get: key => client.get(key),
        blpop: (key, seconds) => blocked.blpop(key, seconds),
        info: section => client.info(section),
      }
    },
  ],
  [
    'createIoredisMock, cluster',
    async clock => {
      const cluster = await createIoredisMock({
        clock,
        cluster: { masters: 3, replicas: 1 },
      })
      // ioredis lists the nodes once it has read the slots.
      await once(cluster, 'ready')
      const blocked = cluster.duplicate()
      cleanups.push(() => Promise.all([cluster.quit(), blocked.quit()]))
      return {
        set: (key, seconds) => cluster.set(key, 'v', 'EX', seconds),
        get: key => cluster.get(key),
        blpop: (key, seconds) => blocked.blpop(key, seconds),
        info: async section => {
          const nodes = cluster.nodes('master')
          assert.strictEqual(nodes.length, 3)
          return (await Promise.all(nodes.map(n => n.info(section)))).join('')
        },
      }
    },
  ],
  [
    'createNodeRedisMock',
    async clock => {
      const client = await createNodeRedisMock({ clock })
      const blocked = client.duplicate()
      cleanups.push(async () => {
        await blocked.close()
        await client.close()
      })
      return {
        set: (key, seconds) => client.set(key, 'v', { EX: seconds }),
        get: key => client.get(key),
        blpop: (key, seconds) => blocked.blPop(key, seconds),
        info: async section =>
          String(await client.sendCommand(['INFO', section])),
      }
    },
  ],
  [
    'createNodeRedisMock, cluster',
    async clock => {
      const cluster = await createNodeRedisMock({
        clock,
        cluster: { masters: 3, replicas: 1 },
      })
      const blocked = cluster.duplicate()
      cleanups.push(async () => {
        await blocked.close()
        await cluster.close()
      })
      return {
        set: (key, seconds) => cluster.set(key, 'v', { EX: seconds }),
        get: key => cluster.get(key),
        blpop: (key, seconds) => blocked.blPop(key, seconds),
        info: async section => {
          let all = ''
          for (const master of cluster.masters) {
            const node = await cluster.nodeClient(master)
            all += String(await node.sendCommand(['INFO', section]))
          }
          return all
        },
      }
    },
  ],
]

/** Until a client is blocked: only then does its wait follow the clock. */
async function untilBlocked(info: Rig['info']): Promise<void> {
  while (!/blocked_clients:[1-9]/.test(await info('clients'))) {
    await new Promise(resolve => setImmediate(resolve))
  }
}

/** The keys the servers behind `info` have expired. */
async function expiredKeys(info: Rig['info']): Promise<number> {
  const counts = (await info('stats')).matchAll(/expired_keys:(\d+)/g)
  return [...counts].reduce((sum, [, count]) => sum + Number(count), 0)
}

for (const [name, build] of BUILDERS) {
  describe(`the clock of ${name}`, () => {
    test('keys expire', TIMEOUT, async () => {
      const clock = new MockClock()
      const mock = await build(clock)
      for (const key of KEYS) await mock.set(key, 100)

      await clock.advanceTime(90_000)
      for (const key of KEYS) assert.strictEqual(await mock.get(key), 'v')
      await clock.advanceTime(10_000)

      // The sweep is done: no command had to look at the keys.
      assert.strictEqual(await expiredKeys(mock.info), KEYS.length)
      for (const key of KEYS) assert.strictEqual(await mock.get(key), null)
    })

    test('a pending BLPOP times out', TIMEOUT, async () => {
      const clock = new MockClock()
      const mock = await build(clock)
      // createInMemoryClient() is one connection, which a BLPOP keeps busy.
      const shared = name === 'createInMemoryClient'
      const pending = mock.blpop('jobs', 3600)
      if (shared) await new Promise(resolve => setImmediate(resolve))
      else await untilBlocked(mock.info)

      await clock.advanceTime(HOUR)

      assert.strictEqual(await pending, null)
    })
  })
}

describe('MockClock', () => {
  test('setTime moves to a time, back too', async () => {
    const clock = new MockClock()
    const client = await createInMemoryClient({ clock })
    cleanups.push(() => client.close())
    const seconds = async () =>
      Number(((await client.command('TIME')) as string[])[0])

    await clock.setTime(new Date('2040-01-01T00:00:00Z'))
    const later = (await seconds()) - Date.UTC(2040, 0, 1) / 1000
    assert.ok(later >= 0 && later < 5, `${later} s later`)
    await clock.setTime(Date.UTC(2020, 0, 1))
    const earlier = (await seconds()) - Date.UTC(2020, 0, 1) / 1000
    assert.ok(earlier >= 0 && earlier < 5, `${earlier} s later`)
  })

  test('rejects an invalid time', async () => {
    const clock = new MockClock()
    for (const ms of [-1, 1.5, NaN]) {
      await assert.rejects(clock.advanceTime(ms), /Invalid time to advance/)
      await assert.rejects(clock.setTime(ms), /Invalid time/)
    }
  })

  test('a mock built after a move starts at the moved time', async () => {
    const clock = new MockClock()
    await clock.advanceTime(HOUR)
    const client = await createInMemoryClient({
      clock,
      seed: [{ key: 'k', type: 'string', value: 'v', ttlMs: 60_000 }],
    })
    cleanups.push(() => client.close())

    const ttl = Number(await client.command('PTTL', 'k'))
    assert.ok(ttl > 50_000 && ttl <= 60_000, `PTTL is ${ttl}`)
    const at = Number(await client.command('PEXPIRETIME', 'k'))
    assert.ok(at > Date.now() + HOUR, `PEXPIRETIME is ${at}`)
  })

  test('moves every mock it was given to, and no other', async () => {
    const clock = new MockClock()
    const first = await createInMemoryClient({ clock })
    const second = await createNodeRedisMock({ clock })
    const other = await createInMemoryClient()
    cleanups.push(
      () => first.close(),
      () => second.close(),
      () => other.close(),
    )
    await first.command('SET', 'k', 'v', 'EX', 100)
    await second.set('k', 'v', { EX: 100 })
    await other.command('SET', 'k', 'v', 'EX', 100)

    await clock.advanceTime(100_000)

    assert.strictEqual(await first.command('GET', 'k'), null)
    assert.strictEqual(await second.get('k'), null)
    assert.strictEqual(await other.command('GET', 'k'), 'v')
  })

  test('sweeps a mock again once it is reopened', async () => {
    const clock = new MockClock()
    const client = await createNodeRedisMock({ clock })
    cleanups.push(() => client.close())
    const info = async (section: string) =>
      String(await client.sendCommand(['INFO', section]))
    await client.set('k', 'v', { EX: 100 })

    await client.close()
    await clock.advanceTime(50_000)
    await client.connect()
    assert.strictEqual(await client.get('k'), 'v')
    await clock.advanceTime(50_000)

    assert.strictEqual(await expiredKeys(info), 1)
    assert.strictEqual(await client.get('k'), null)
  })
})

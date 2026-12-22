import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { InMemoryRedisClient, type SeedEntry } from '../src'
import { createRedisCommandExecutor } from '../src/internal'
import {
  createRedisMock,
  type CreateRedisMockOptions,
  type RedisMock,
} from '../src/mock'
import type { RedisServerState } from '../src/state'

// The seed() / flush() / reset() contract of the mock facade (#716). These are
// mock-only APIs: the expected values are the documented ones, not a server's.

let mock: RedisMock
const clients: InMemoryRedisClient[] = []

afterEach(async () => {
  for (const client of clients.splice(0)) client.close()
  await mock?.close()
})

async function newMock(options?: CreateRedisMockOptions): Promise<RedisMock> {
  mock = await createRedisMock(options)
  return mock
}

function connect(server: RedisServerState): InMemoryRedisClient {
  const client = new InMemoryRedisClient({
    server,
    executor: createRedisCommandExecutor(),
  })
  clients.push(client)
  return client
}

function servers(): RedisServerState[] {
  return mock.nodes?.map(node => node.server) ?? [mock.state!]
}

function keyCount(): number {
  return servers()
    .flatMap(server => server.databases)
    .reduce((count, database) => count + database.size(), 0)
}

/** An entry plain JavaScript (or a cast) can pass and the types refuse. */
function untyped(entry: Record<string, unknown>): SeedEntry {
  return entry as unknown as SeedEntry
}

const VALID: SeedEntry = { key: 'good', type: 'string', value: 'v' }

const INVALID: [name: string, entry: SeedEntry, error: RegExp][] = [
  ['a zero ttlMs', { ...VALID, key: 'k', ttlMs: 0 }, /Invalid ttlMs 0 .*"k"/],
  ['a negative ttlMs', { ...VALID, ttlMs: -1 }, /Invalid ttlMs/],
  ['a NaN ttlMs', { ...VALID, ttlMs: NaN }, /Invalid ttlMs/],
  ['a fractional ttlMs', { ...VALID, ttlMs: 1.5 }, /Invalid ttlMs/],
  ['an out-of-range ttlMs', { ...VALID, ttlMs: 1e300 }, /Invalid ttlMs/],
  ['a missing database', { ...VALID, db: 99 }, /Database 99 does not exist/],
  [
    'a NaN zset score',
    { key: 'z', type: 'zset', value: { ok: 1, bad: NaN } },
    /Invalid zset score NaN .*"bad" .*"z"/,
  ],
  [
    'a non-number zset score',
    untyped({ key: 'z', type: 'zset', value: { a: '1' } }),
    /Invalid zset score/,
  ],
  [
    'an unknown type',
    untyped({ key: 'x', type: 'stream', value: [] }),
    /Unsupported seed type "stream" .*"x"/,
  ],
  [
    'a key that is not a string',
    untyped({ key: 7, type: 'string', value: 'v' }),
    /Invalid seed key/,
  ],
  [
    'a missing string value',
    untyped({ key: 's', type: 'string' }),
    /Invalid string value .*"s"/,
  ],
  [
    'a missing hash field value',
    untyped({ key: 'h', type: 'hash', value: { a: 'x', b: undefined } }),
    /Invalid hash value .*"h"/,
  ],
  [
    'a hash given as a Map',
    untyped({ key: 'h', type: 'hash', value: new Map([['a', '1']]) }),
    /Invalid hash value .*"h"/,
  ],
  [
    'a list given as a string',
    untyped({ key: 'l', type: 'list', value: 'abc' }),
    /Invalid list value .*"l"/,
  ],
  [
    'a null set member',
    untyped({ key: 's', type: 'set', value: ['a', null] }),
    /Invalid set value .*"s"/,
  ],
]

describe('seed() rejects an invalid batch without writing any of it', () => {
  for (const [name, entry, error] of INVALID) {
    test(name, async () => {
      await newMock()
      await assert.rejects(mock.seed([VALID, entry, VALID]), error)
      assert.strictEqual(keyCount(), 0)
    })
  }

  test('on a cluster, across every node', async () => {
    await newMock({ cluster: { masters: 3 } })
    const entries: SeedEntry[] = Array.from({ length: 20 }, (_, i) => ({
      key: `key:${i}`,
      type: 'string',
      value: i,
    }))
    await assert.rejects(
      mock.seed([...entries, { ...VALID, ttlMs: 0 }]),
      /Invalid ttlMs/,
    )
    await assert.rejects(
      mock.seed([...entries, { ...VALID, db: 1 }]),
      /Database 1 does not exist/,
    )
    assert.strictEqual(keyCount(), 0)
  })

  test('leaves a key that already existed as it was', async () => {
    await newMock()
    const client = connect(mock.state!)
    await client.command('RPUSH', 'good', 'before')
    await assert.rejects(mock.seed([VALID, { ...VALID, ttlMs: 0 }]))
    assert.deepStrictEqual(await client.command('LRANGE', 'good', 0, -1), [
      'before',
    ])
  })
})

describe('seed() accepts', () => {
  test('infinite zset scores, as ZADD does', async () => {
    await newMock()
    await mock.seed([
      { key: 'z', type: 'zset', value: { hi: Infinity, lo: -Infinity } },
    ])
    assert.deepStrictEqual(
      await connect(mock.state!).command('ZRANGE', 'z', 0, -1, 'WITHSCORES'),
      ['lo', '-inf', 'hi', 'inf'],
    )
  })
})

describe('seed() replaces the key it seeds', () => {
  const batch: SeedEntry[] = [
    { key: 'string', type: 'string', value: 'v' },
    { key: 'hash', type: 'hash', value: { a: 1 } },
    { key: 'list', type: 'list', value: ['a', 'b'] },
    { key: 'set', type: 'set', value: ['x', 'y'] },
    { key: 'zset', type: 'zset', value: { m: 1 } },
  ]

  function snapshot() {
    const database = mock.state!.getDatabase(0)
    return batch.map(({ key }) => ({
      key,
      value: database.get(Buffer.from(key)),
      expiration: database.getExpiration(Buffer.from(key)),
    }))
  }

  test('seeding a batch twice leaves the same state', async () => {
    await newMock()
    await mock.seed(batch)
    const once = snapshot()
    await mock.seed(batch)
    assert.deepStrictEqual(snapshot(), once)
  })

  test('drops what commands added since, and the TTL', async () => {
    await newMock()
    await mock.seed(batch)
    const once = snapshot()

    const client = connect(mock.state!)
    await client.command('APPEND', 'string', 'more')
    await client.command('HSET', 'hash', 'b', '2')
    await client.command('RPUSH', 'list', 'c')
    await client.command('SADD', 'set', 'z')
    await client.command('ZADD', 'zset', '2', 'n')
    for (const { key } of batch) await client.command('EXPIRE', key, 100)

    await mock.seed(batch)
    assert.deepStrictEqual(snapshot(), once)
  })

  test('whatever type the key held', async () => {
    await newMock()
    await mock.seed(batch)
    const once = snapshot()
    await mock.seed(
      batch.map(({ key }, i) => ({ ...batch[(i + 1) % batch.length], key })),
    )
    await mock.seed(batch)
    assert.deepStrictEqual(snapshot(), once)
  })

  test('the last entry of a batch wins for a repeated key', async () => {
    await newMock()
    await mock.seed([
      { key: 'k', type: 'list', value: ['a'], ttlMs: 50_000 },
      { key: 'k', type: 'list', value: ['b'] },
    ])
    const client = connect(mock.state!)
    assert.deepStrictEqual(await client.command('LRANGE', 'k', 0, -1), ['b'])
    assert.strictEqual(await client.command('TTL', 'k'), -1)
  })

  test('an empty collection leaves no key', async () => {
    await newMock()
    const empty: SeedEntry[] = [
      { key: 'hash', type: 'hash', value: {} },
      { key: 'list', type: 'list', value: [], ttlMs: 50_000 },
      { key: 'set', type: 'set', value: [] },
      { key: 'zset', type: 'zset', value: {} },
    ]
    await mock.seed(empty)
    assert.strictEqual(keyCount(), 0)

    await mock.seed(batch.slice(1))
    await mock.seed(empty)
    assert.strictEqual(keyCount(), 0)
  })

  test('on a cluster, replicas included', async () => {
    await newMock({ cluster: { masters: 2, replicas: 1 } })
    const list: SeedEntry[] = [{ key: 'l', type: 'list', value: ['a', 'b'] }]
    await mock.seed(list)
    await mock.seed(list)
    const copies = servers()
      .map(server => server.getDatabase(0).getList(Buffer.from('l')))
      .filter(value => value !== null)
    assert.strictEqual(copies.length, 2)
    for (const { values } of copies) {
      assert.deepStrictEqual(values.map(String), ['a', 'b'])
    }
  })
})

/** Parameters of every kind of store, and a value none of them defaults to. */
const CHANGED_CONFIG = {
  'notify-keyspace-events': 'AKE',
  'proto-max-bulk-len': '1048576',
  maxclients: '50',
  maxmemory: '1048576',
  'hash-max-listpack-entries': '1',
}

const TOPOLOGIES: [name: string, options: CreateRedisMockOptions][] = [
  ['standalone', {}],
  ['cluster', { cluster: { masters: 2, replicas: 1 } }],
]

for (const [name, options] of TOPOLOGIES) {
  describe(`flush() and reset() on a ${name} mock`, () => {
    function readConfig(client: InMemoryRedisClient): Promise<unknown[]> {
      return Promise.all(
        Object.keys(CHANGED_CONFIG).map(param =>
          client.command('CONFIG', 'GET', param),
        ),
      )
    }

    /** Change the config, load a script and store a key on every node. */
    async function change() {
      const nodes = []
      for (const server of servers()) {
        const client = connect(server)
        const defaults = await readConfig(client)
        for (const [param, value] of Object.entries(CHANGED_CONFIG)) {
          await client.command('CONFIG', 'SET', param, value)
        }
        const changed = await readConfig(client)
        assert.notDeepStrictEqual(changed, defaults)
        const sha = String(await client.command('SCRIPT', 'LOAD', 'return 1'))
        server.getDatabase(0).setString(Buffer.from('k'), Buffer.from('v'))
        nodes.push({ client, defaults, changed, sha })
      }
      return nodes
    }

    test('reset() clears the data, the config and the scripts', async () => {
      await newMock(options)
      const nodes = await change()
      await mock.reset()
      assert.strictEqual(keyCount(), 0)
      for (const { client, defaults, sha } of nodes) {
        assert.deepStrictEqual(await readConfig(client), defaults)
        assert.deepStrictEqual(
          await client.command('SCRIPT', 'EXISTS', sha),
          [0],
        )
      }
    })

    test('flush() clears the data only', async () => {
      await newMock(options)
      const nodes = await change()
      await mock.flush()
      assert.strictEqual(keyCount(), 0)
      for (const { client, changed, sha } of nodes) {
        assert.deepStrictEqual(await readConfig(client), changed)
        assert.deepStrictEqual(
          await client.command('SCRIPT', 'EXISTS', sha),
          [1],
        )
      }
    })

    for (const method of ['flush', 'reset'] as const) {
      test(`${method}() waits for the turn of a running command`, async () => {
        await newMock(options)
        await change()
        const stored = keyCount()
        const turns = await Promise.all(
          servers().map(server => server.turnQueue.waitTurn()),
        )
        const done = mock[method]()
        await new Promise(resolve => setImmediate(resolve))
        assert.strictEqual(keyCount(), stored)

        for (const turn of turns) turn.release()
        await done
        assert.strictEqual(keyCount(), 0)
      })
    }
  })
}

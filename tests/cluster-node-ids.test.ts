import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { Redis } from 'ioredis'
import { createRedisCluster, createRedisMock, createRedisServer } from '../src'
import { createByteCluster } from './valkey-cluster'

// #858: a node's id is 40 random hex digits (`getRandomHexChars`, redis@7.4.4
// cluster_legacy.c:1316). Probed on redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0
// and valkey 8.0.0, 9.0.0. The seed is mock-only.

const NODE_ID = /^[0-9a-f]{40}$/
const cluster = { masters: 2, replicas: 1 }

const cleanups: (() => unknown)[] = []

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup()
})

type Node = { id: string; port: number }
const idsOf = (nodes: readonly Node[]) => nodes.map(({ id }) => id)

async function createMock(randomSeed?: number) {
  const mock = await createRedisMock({ cluster, randomSeed })
  cleanups.push(() => mock.close())
  return { mock, nodes: mock.nodes! }
}

/** What each node answers to CLUSTER MYID. */
async function askIds(nodes: readonly Node[]): Promise<string[]> {
  return Promise.all(
    nodes.map(async ({ port }) => {
      const redis = new Redis(port)
      try {
        return await redis.cluster('MYID')
      } finally {
        redis.disconnect()
      }
    }),
  )
}

describe('cluster node ids (#858)', () => {
  for (const profile of [
    'redis-6.2',
    'redis-7.0',
    'redis-7.2',
    'redis-7.4',
    'redis-8.0',
    'valkey-8.0',
    'valkey-9.0',
  ] as const) {
    test(`40 hex digits, another for every node (${profile})`, async () => {
      const { nodes, connect, close } = createByteCluster(profile, {
        masters: 3,
        replicasPerMaster: 2,
        randomSeed: undefined,
      })
      cleanups.push(close)
      for (const node of nodes) {
        assert.match(node.id, NODE_ID)
        assert.strictEqual(
          await connect(node)('CLUSTER MYID'),
          `$40\r\n${node.id}\r\n`,
        )
      }
      assert.strictEqual(new Set(idsOf(nodes)).size, 9)
    })
  }

  test("a handle's id is the node's, and CLUSTER SETSLOT takes it", async () => {
    const { nodes } = await createMock()
    assert.deepStrictEqual(await askIds(nodes), idsOf(nodes))

    const [source, target] = nodes
    const redis = new Redis(source.port)
    cleanups.push(() => redis.disconnect())
    assert.strictEqual(
      await redis.cluster('SETSLOT', 3300, 'MIGRATING', target.id),
      'OK',
    )
    assert.ok(
      String(await redis.cluster('NODES')).includes(`[3300->-${target.id}]`),
    )
  })

  test('are kept by restart()', async () => {
    const { mock, nodes } = await createMock()
    const before = idsOf(nodes)
    await mock.restart()
    assert.deepStrictEqual(idsOf(mock.nodes!), before)
    assert.deepStrictEqual(await askIds(mock.nodes!), before)
  })

  test('differ between two mocks without a seed', async () => {
    const ids = [
      ...idsOf((await createMock()).nodes),
      ...idsOf((await createMock()).nodes),
    ]
    assert.strictEqual(new Set(ids).size, 8)
  })

  test('repeat with randomSeed, whichever factory takes it', async () => {
    const { nodes } = await createMock(42)
    const ids = idsOf(nodes)
    assert.strictEqual(new Set(ids).size, 4)
    for (const id of ids) assert.match(id, NODE_ID)

    assert.deepStrictEqual(idsOf((await createMock(42)).nodes), ids)
    const server = await createRedisServer({ cluster, randomSeed: 42 })
    cleanups.push(() => server.close())
    assert.deepStrictEqual(idsOf(server.nodes), ids)
    const built = createRedisCluster({
      masters: 2,
      replicasPerMaster: 1,
      basePort: 0,
      randomSeed: 42,
    })
    await built.listen()
    cleanups.push(() => built.close())
    assert.deepStrictEqual(idsOf(built.nodes), ids)

    for (const other of [0, 43]) {
      const others = idsOf((await createMock(other)).nodes)
      assert.strictEqual(new Set([...ids, ...others]).size, 8)
    }
  })

  test('leave the draws of the commands as the seed makes them', async () => {
    const { nodes } = await createMock(42)
    const standalone = await createRedisServer({
      databaseCount: 1,
      randomSeed: 42,
    })
    cleanups.push(() => standalone.close())
    const drawn = standalone.state.random.next()
    for (const { server } of nodes) {
      assert.strictEqual(server.random.next(), drawn)
    }
  })
})

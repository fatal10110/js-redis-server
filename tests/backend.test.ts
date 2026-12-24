import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  createIoredisMock,
  createNodeRedisMock,
  createRedisMock,
  createRedisServer,
} from '../src'
import { createBackend } from '../src/backend'
import type { RedisServerState, RedisServerStateOptions } from '../src/internal'

// #368, #372: every factory builds its server with createBackend().

const KEY = Buffer.from('k')
const read = (state: RedisServerState) =>
  state.getDatabase(0).getString(KEY)?.toString()

describe('createBackend', () => {
  test('a standalone server is a backend of one node', async () => {
    const backend = createBackend()
    const [node] = backend.nodes
    assert.strictEqual(backend.nodes.length, 1)
    assert.deepStrictEqual(backend.topology.nodes, [])
    assert.strictEqual(node.state.databases.length, 16)
    assert.strictEqual(node.state.clusterEnabled, false)
    assert.strictEqual(backend.resolve('127.0.0.1', 6379), node)
    assert.strictEqual(backend.resolve('127.0.0.1', 6380), undefined)

    await backend.seed([{ key: 'k', type: 'string', value: 'v' }])
    assert.strictEqual(read(node.state), 'v')
    await backend.flush()
    assert.strictEqual(read(node.state), undefined)
    backend.close()
  })

  test('a cluster seeds by slot, and close() ends its replication until reopen()', async () => {
    const backend = createBackend({
      cluster: { masters: 2, replicas: 1, basePort: 7000 },
    })
    assert.deepStrictEqual(
      backend.nodes.map(({ port, state }) => [port, state.databases.length]),
      [
        [7000, 1],
        [7001, 1],
        [7002, 1],
        [7003, 1],
      ],
    )

    await backend.seed([{ key: 'k', type: 'string', value: 'v1' }])
    const { topology } = backend
    const owner = topology.getSlotOwner(topology.calculateSlot(KEY))!
    const master = backend.nodes.find(({ id }) => id === owner.id)!.state
    const replica = backend.nodes.find(
      ({ state }) => state.clusterNode?.masterId === owner.id,
    )!.state
    const holders = backend.nodes.filter(({ state }) => read(state) === 'v1')
    assert.deepStrictEqual(
      new Set(holders.map(({ state }) => state)),
      new Set([master, replica]),
    )

    backend.close()
    master.getDatabase(0).setString(KEY, Buffer.from('v2'))
    assert.strictEqual(read(replica), 'v1')
    backend.reopen()
    assert.strictEqual(read(replica), 'v2')
    master.getDatabase(0).setString(KEY, Buffer.from('v3'))
    assert.strictEqual(read(replica), 'v3')
    backend.close()
  })

  test('resolves the compatibility profile once', () => {
    const compatibility = { flavor: 'valkey', version: '8.0.0' } as const
    for (const backend of [
      createBackend({ compatibility }),
      createBackend({
        compatibility,
        cluster: { masters: 2, replicas: 1, basePort: 0 },
      }),
    ]) {
      const { profile } = backend.nodes[0].state
      assert.strictEqual(profile.flavor, 'valkey')
      for (const { state, executor } of backend.nodes) {
        assert.strictEqual(state.profile, profile)
        assert.strictEqual(executor.profile, profile)
      }
      backend.close()
    }
  })
})

describe('cluster options', () => {
  const cluster = { masters: 2, replicas: 1 }

  test('every factory takes { masters, replicas }', async () => {
    const server = await createRedisServer({ cluster })
    assert.strictEqual(server.nodes.length, 4)
    await server.close()

    const mock = await createRedisMock({ cluster })
    assert.strictEqual(mock.nodes?.length, 4)
    await mock.close()

    const nodeRedis = await createNodeRedisMock({
      cluster: { ...cluster, useReplicas: true },
    })
    assert.strictEqual(nodeRedis.replicas.length, 2)
    await nodeRedis.close()

    const ioredis = await createIoredisMock({ cluster })
    await ioredis.set('k', 'v')
    assert.strictEqual(ioredis.nodes('slave').length, 2)
    await ioredis.quit()
  })

  test('createIoredisMock keeps replicasPerMaster, the older name', async () => {
    const ioredis = await createIoredisMock({
      cluster: { masters: 2, replicasPerMaster: 1 },
    })
    await ioredis.set('k', 'v')
    assert.strictEqual(ioredis.nodes('slave').length, 2)
    await ioredis.quit()
  })

  test('createRedisMock takes databasesPerNode, as createRedisServer does', async () => {
    const options = { cluster: { masters: 1 }, databasesPerNode: 4 }
    const mock = await createRedisMock(options)
    assert.strictEqual(mock.nodes?.[0].server.databases.length, 4)
    await mock.close()

    const server = await createRedisServer(options)
    assert.strictEqual(server.nodes[0].server.databases.length, 4)
    await server.close()
  })
})

test('RedisServerStateOptions injects no collaborators', () => {
  // `tsc -p tsconfig.check.json` is the check.
  type Injected = Extract<
    keyof RedisServerStateOptions,
    'monitorFeed' | 'pubsubBroker' | 'scriptCache' | 'functionRegistry'
  >
  const none: [Injected] extends [never] ? true : false = true
  assert.ok(none)
})

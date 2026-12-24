import { test } from 'node:test'
import assert from 'node:assert'
import type { Cluster, Redis } from 'ioredis'
import {
  createIoredisMock,
  createNodeRedisMock,
  type CreateNodeRedisMockOptions,
  type NodeRedisMockClient,
  type NodeRedisMockCluster,
} from '../../src/index'

// #712: the factories return the client their options ask for, so the examples
// in docs/SOCKETLESS-MOCKS.md (copied below, with the option forms around them) need no
// cast. `tsc -p tsconfig.check.json` is the check; the run is a smoke test.

/** Compiles only when `T` is exactly `U`. */
type Exactly<T, U> =
  (<X>() => X extends T ? 1 : 2) extends <X>() => X extends U ? 1 : 2
    ? T
    : never

test('docs/SOCKETLESS-MOCKS.md: createNodeRedisMock()', async () => {
  const client = await createNodeRedisMock()
  await client.set('k', 'v')
  await client.get('k')
  await client.zAdd('z', { score: 2.5, value: 'm' })
  await client.zScore('z', 'm')
  await client.multi().zScore('z', 'm').incr('n').exec()
  await client.sendCommand(['HSET', 'h', 'f1', 'a'])
  await client.quit()

  const resp2 = await createNodeRedisMock({ RESP: 2 })
  await resp2.sendCommand(['ZSCORE', 'z', 'm'])
  await resp2.quit()
})

test('docs/SOCKETLESS-MOCKS.md: createNodeRedisMock({ cluster })', async () => {
  const cluster = await createNodeRedisMock({
    cluster: { masters: 3, replicas: 1 },
  })
  await cluster.set('alpha', '1')
  assert.strictEqual(
    await cluster.sendCommand('alpha', true, ['GET', 'alpha']),
    '1',
  )
  assert.strictEqual(cluster.masters.length, 3)
  const second = cluster.duplicate()
  await second.get('alpha')
  await second.quit()
  await cluster.quit()
})

test('docs/SOCKETLESS-MOCKS.md: createIoredisMock()', async () => {
  const redis = await createIoredisMock()
  await redis.hset('h', 'f1', 'a', 'f2', 'b')
  await redis.quit()

  const cluster = await createIoredisMock({
    cluster: { masters: 3, replicas: 1 },
  })
  await cluster.set('alpha', '1')
  assert.strictEqual(cluster.nodes('master').length, 3)
  await cluster.quit()
})

test('the options decide the client type', async () => {
  const redis = await createIoredisMock({ cluster: false })
  const ioredisCluster = await createIoredisMock({ cluster: { masters: 1 } })
  const client = await createNodeRedisMock({ databaseCount: 1 })
  const cluster = await createNodeRedisMock({ cluster: { masters: 1 } })
  const fromOptions = (options: CreateNodeRedisMockOptions) =>
    createNodeRedisMock(options)
  const either = await fromOptions({})

  const typed: [
    Exactly<typeof redis, Redis>,
    Exactly<typeof ioredisCluster, Cluster>,
    Exactly<typeof client, NodeRedisMockClient>,
    Exactly<typeof cluster, NodeRedisMockCluster>,
    Exactly<typeof either, NodeRedisMockClient | NodeRedisMockCluster>,
  ] = [redis, ioredisCluster, client, cluster, either]
  await Promise.all(typed.map(created => created.quit()))
})

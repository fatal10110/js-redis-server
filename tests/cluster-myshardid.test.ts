import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { createByteCluster } from './valkey-cluster'

// #864: CLUSTER MYSHARDID, as cluster nodes of redis-server 7.2.4 and
// valkey-server 9.0.0 answer it.

const SHARD_ID = /^\$40\r\n[0-9a-f]{40}\r\n$/

function open(t: TestContext, ...args: Parameters<typeof createByteCluster>) {
  const cluster = createByteCluster(...args)
  t.after(() => cluster.close())
  return cluster
}

describe('CLUSTER MYSHARDID', () => {
  for (const profile of [
    'redis-7.2',
    'redis-7.4',
    'redis-8.0',
    'valkey-8.0',
    'valkey-9.0',
  ] as const) {
    test(`is one id per shard (${profile})`, async t => {
      const cluster = open(t, profile, { masters: 2, replicasPerMaster: 1 })
      const [first, second, replicaOfFirst, replicaOfSecond] =
        await Promise.all(
          cluster.nodes.map(node => cluster.connect(node)('CLUSTER MYSHARDID')),
        )
      assert.match(first, SHARD_ID)
      assert.match(second, SHARD_ID)
      assert.notStrictEqual(first, second)
      assert.strictEqual(replicaOfFirst, first)
      assert.strictEqual(replicaOfSecond, second)
    })

    test(`in MULTI, in a script, with an argument (${profile})`, async t => {
      const run = open(t, profile).connect()
      const id = await run('cluster myshardid')
      assert.match(id, SHARD_ID)
      assert.strictEqual(await run('MULTI'), '+OK\r\n')
      assert.strictEqual(await run('CLUSTER MYSHARDID'), '+QUEUED\r\n')
      assert.strictEqual(await run('EXEC'), `*1\r\n${id}`)
      assert.strictEqual(
        await run(['EVAL', "return redis.pcall('cluster', 'myshardid')", '0']),
        id,
      )
      assert.strictEqual(
        await run('CLUSTER MYSHARDID x'),
        "-ERR wrong number of arguments for 'cluster|myshardid' command\r\n",
      )
    })
  }

  test('is unknown before Redis 7.2', async t => {
    assert.strictEqual(
      await open(t, 'redis-6.2').connect()('CLUSTER MYSHARDID'),
      "-ERR Unknown subcommand or wrong number of arguments for 'MYSHARDID'. Try CLUSTER HELP.\r\n",
    )
    assert.strictEqual(
      await open(t, 'redis-7.0').connect()('CLUSTER MYSHARDID'),
      "-ERR unknown subcommand 'MYSHARDID'. Try CLUSTER HELP.\r\n",
    )
  })

  test('changes on a replica made a master (REPLICATE NO ONE)', async t => {
    const cluster = open(t, 'valkey-9.0', { replicasPerMaster: 2 })
    const [onMaster, onReplica, onSibling] = cluster.nodes.map(node =>
      cluster.connect(node),
    )
    const before = await onMaster('CLUSTER MYSHARDID')
    // A master keeps its shard.
    assert.strictEqual(await onMaster('CLUSTER REPLICATE NO ONE'), '+OK\r\n')
    assert.strictEqual(await onReplica('CLUSTER REPLICATE NO ONE'), '+OK\r\n')

    const own = await onReplica('CLUSTER MYSHARDID')
    assert.match(own, SHARD_ID)
    assert.notStrictEqual(own, before)
    assert.strictEqual(await onMaster('CLUSTER MYSHARDID'), before)
    assert.strictEqual(await onSibling('CLUSTER MYSHARDID'), before)
  })
})

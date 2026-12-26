import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { createByteCluster } from './valkey-cluster'

// #952: `databases` and `cluster-databases` on a cluster node. From 7.2 a node
// sets `databases` to 1 at startup (redis@7.2.0 config.c:622, valkey@7.2.5
// alike); valkey 9.0 keeps it and counts a node's databases in
// `cluster-databases` (valkey@9.0.0 config.c:3303, server.c:2902). Captured
// from nodes of redis 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey 8.0.0,
// 9.0.0 (with one and with four databases).

const open: { close(): void }[] = []

afterEach(() => {
  while (open.length > 0) open.pop()?.close()
})

function connect(
  profile: Parameters<typeof createByteCluster>[0],
  databasesPerNode?: number,
) {
  const cluster = createByteCluster(profile, { databasesPerNode })
  open.push(cluster)
  return cluster.connect()
}

const databases = (count: number) =>
  `$9\r\ndatabases\r\n$${String(count).length}\r\n${count}\r\n`
const clusterDatabases = (count: number) =>
  `$17\r\ncluster-databases\r\n$1\r\n${count}\r\n`
const immutable = (name: string) =>
  `-ERR CONFIG SET failed (possibly related to argument '${name}') - can't set immutable config\r\n`

describe('databases and cluster-databases of a cluster node (#952)', () => {
  for (const [profile, count] of [
    ['redis-6.2', 16],
    ['redis-7.0', 16],
    ['redis-7.2', 1],
    ['redis-7.4', 1],
    ['redis-8.0', 1],
    ['valkey-8.0', 1],
  ] as const) {
    test(`${profile} answers ${count} and has no cluster-databases`, async () => {
      const run = connect(profile)
      const pair = `*2\r\n${databases(count)}`
      assert.strictEqual(await run('CONFIG GET databases'), pair)
      assert.strictEqual(await run('CONFIG GET *databases*'), pair)
      assert.strictEqual(await run('CONFIG GET cluster-databases'), '*0\r\n')
      assert.strictEqual(
        await run('CONFIG SET cluster-databases 4'),
        profile === 'redis-6.2'
          ? '-ERR Unsupported CONFIG parameter: cluster-databases\r\n'
          : "-ERR Unknown option or number of arguments for CONFIG SET - 'cluster-databases'\r\n",
      )
    })
  }

  for (const count of [undefined, 4]) {
    test(`valkey-9.0 with databasesPerNode ${count}`, async () => {
      const run = connect('valkey-9.0', count)
      const perNode = clusterDatabases(count ?? 1)
      for (const [command, expected] of [
        ['CONFIG GET databases', `*2\r\n${databases(16)}`],
        ['CONFIG GET cluster-databases', `*2\r\n${perNode}`],
        ['CONFIG GET *databases*', `*4\r\n${perNode}${databases(16)}`],
        ['CONFIG SET databases 4', immutable('databases')],
        ['CONFIG SET cluster-databases 4', immutable('cluster-databases')],
        ['CONFIG GET cluster-databases', `*2\r\n${perNode}`],
      ]) {
        assert.strictEqual(await run(command), expected, command)
      }
    })
  }
})

import { describe, test } from 'node:test'
import assert from 'node:assert'

import { buildClusterNodes } from '../src/cluster'
import { resetConfig } from '../src/commands/config'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  type RedisValue,
} from '../src/internal'

// #961: Valkey's import mode where a shared real server cannot be used: replies
// that cover a whole database, replicas, and what crashes valkey-server 9.0.0.
// The replies of one server were captured from valkey-server 9.0.0; the rest
// goes by its source. The commands on single keys are in
// tests-integration/compatibility/import-mode.test.ts.

function show(value: RedisValue): unknown {
  switch (value.kind) {
    case 'simple-string':
      return value.value
    case 'bulk-string':
    case 'verbatim':
      return value.value === null ? null : value.value.toString()
    case 'integer':
      return Number(value.value)
    case 'null':
      return null
    case 'array':
      return value.items.map(show)
    case 'map':
      return value.entries.flat().map(show)
    case 'error':
      return `${value.code} ${value.message}`
    default:
      return value
  }
}

type Run = (command: string) => Promise<unknown>

function connect(
  server: RedisServerState,
  executor = createRedisCommandExecutor({ compatibility: server.profile }),
): Run {
  const session = new ClientSession({ server, executor })
  return async command => {
    const [name, ...args] = command.split(' ')
    const result = await session.execute(
      name,
      args.map(arg => Buffer.from(arg)),
    )
    return show(result.value)
  }
}

/** A server in import mode, its import source and another client. */
async function createServer() {
  const server = new RedisServerState({
    compatibility: 'valkey-9.0',
    activeExpiryIntervalMs: false,
  })
  const source = connect(server)
  const other = connect(server)
  assert.strictEqual(await other('CONFIG SET import-mode yes'), 'OK')
  assert.strictEqual(await source('CLIENT IMPORT-SOURCE ON'), 'OK')
  return { server, source, other }
}

describe('import mode (#961)', () => {
  test('a database counts expired keys, and lists them for the source', async () => {
    const { server, source, other } = await createServer()
    await other('SET k v PXAT 1')
    assert.strictEqual(server.sweepExpired(), 0)

    for (const run of [other, source]) {
      assert.strictEqual(await run('DBSIZE'), 1)
      assert.match(String(await run('INFO keyspace')), /keys=1,expires=1,/)
      assert.match(String(await run('INFO stats')), /expired_keys:0\r\n/)
      // Every key has a TTL, so RANDOMKEY gives up on one that expired.
      assert.strictEqual(await run('RANDOMKEY'), 'k')
    }
    assert.deepStrictEqual(await other('KEYS *'), [])
    assert.deepStrictEqual(await other('SCAN 0'), ['0', []])
    assert.deepStrictEqual(await source('KEYS *'), ['k'])
    assert.deepStrictEqual(await source('SCAN 0'), ['0', ['k']])

    await other('SET live v')
    for (let i = 0; i < 20; i++) {
      assert.strictEqual(await other('RANDOMKEY'), 'live')
    }
    assert.strictEqual(await other('DBSIZE'), 2)
  })

  test('HINCRBY on an expired field starts anew for another client', async () => {
    const { source, other } = await createServer()
    await other('HSET h f 1 g 2')
    await other('HPEXPIREAT h 1 FIELDS 1 f')
    assert.strictEqual(await other('HINCRBY h f 5'), 5)
    assert.deepStrictEqual(await source('HPTTL h FIELDS 1 f'), [-1])
  })

  test('a negative deadline never ends, and -1 is none', async () => {
    const { other } = await createServer()
    await other('MSET a v b v')
    assert.strictEqual(await other('PEXPIREAT a -5'), 1)
    assert.strictEqual(await other('PEXPIREAT b -1'), 1)
    assert.deepStrictEqual(await other('MGET a b'), ['v', 'v'])
    assert.strictEqual(await other('PTTL a'), 0)
    assert.strictEqual(await other('PEXPIRETIME a'), 0)
    assert.strictEqual(await other('PTTL b'), -1)
  })

  test('a reset of the settings ends it', async () => {
    const { server, other } = await createServer()
    await other('SET k v PXAT 1')
    await resetConfig(server)
    assert.deepStrictEqual(await other('CONFIG GET import-mode'), [
      'import-mode',
      'no',
    ])
    assert.strictEqual(server.sweepExpired(), 1)
    assert.strictEqual(await other('DBSIZE'), 0)
  })

  test('a replica gets the expired keys of its master and hides them', async () => {
    const { nodes, replicationLinks } = buildClusterNodes({
      masters: 1,
      replicasPerMaster: 1,
      basePort: 7000,
      compatibility: 'valkey-9.0',
    })
    try {
      const [master, replica] = nodes.map(({ state, executor }) =>
        connect(state, executor),
      )
      await replica('READONLY')
      await master('CONFIG SET import-mode yes')
      await master('SET k v PXAT 1')
      assert.strictEqual(await replica('DBSIZE'), 1)
      assert.strictEqual(await replica('GET k'), null)

      // The mode of a replica changes nothing: its master expires its keys.
      await replica('CONFIG SET import-mode yes')
      await replica('CLIENT IMPORT-SOURCE ON')
      assert.strictEqual(await replica('GET k'), null)

      assert.deepStrictEqual(
        nodes[0].state
          .getDatabase(0)
          .resyncSnapshot()
          .map(({ key }) => key.toString()),
        ['k'],
      )

      await master('DEL k')
      assert.strictEqual(await replica('DBSIZE'), 0)
    } finally {
      for (const link of replicationLinks) link.close()
      for (const { state } of nodes) state.close()
    }
  })
})

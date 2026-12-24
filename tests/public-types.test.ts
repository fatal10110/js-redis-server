import { describe, test } from 'node:test'
import assert from 'node:assert'
// Types only: `tsc -p tsconfig.check.json` (part of `npm test`) fails here when
// a type named by an exported signature is not exported itself.
import {
  createInMemoryRedis,
  createRedisCluster,
  createRedisServer,
  InMemoryRedisClient,
  type CommandExecutor,
  type EnableDebugCommand,
  type RedisClusterTopology,
  type RedisServerState,
  type Resp2Server,
} from '../src'
import {
  createRedisCommandExecutor,
  RedisServerState as CoreRedisServerState,
  type CommandDispatch,
  type EnableDebugCommand as CoreEnableDebugCommand,
  type ExecutionPolicy,
  type PolicyResult,
} from '../src/internal'

describe('types of the public signatures', () => {
  test('root exports the types its handles and options use', async () => {
    const enableDebugCommand: EnableDebugCommand = 'local'
    const handle = await createRedisServer({ enableDebugCommand })
    try {
      const state: RedisServerState = handle.state
      const server: Resp2Server = handle.server
      const executor: CommandExecutor = createRedisCommandExecutor()
      const client = new InMemoryRedisClient({ server: state, executor })

      assert.strictEqual(server.getAddress(), `127.0.0.1:${handle.port}`)
      assert.strictEqual(await client.command('PING'), 'PONG')
      client.close()
    } finally {
      await handle.close()
    }

    const cluster = createRedisCluster({ masters: 1, basePort: 0 })
    const topology: RedisClusterTopology = cluster.topology
    assert.strictEqual(topology.getNode(cluster.nodes[0].id)?.role, 'master')
    await cluster.close()
  })

  test('core exports the types a custom execution policy uses', async () => {
    const seen: string[] = []
    const policy: ExecutionPolicy = {
      name: 'record',
      beforeExecute(plan, _ctx, dispatch: CommandDispatch): PolicyResult {
        assert.strictEqual(dispatch.postponed, undefined)
        seen.push(plan.definition.name)
      },
    }
    const enableDebugCommand: CoreEnableDebugCommand = 'no'
    const state = new CoreRedisServerState({ enableDebugCommand })
    const client = new InMemoryRedisClient({
      server: state,
      executor: createRedisCommandExecutor({ policies: [policy] }),
    })

    await client.command('SET', 'k', 'v')
    assert.deepStrictEqual(seen, ['set'])
    client.close()
    state.close()
  })
})

test('connections of one createInMemoryRedis instance share its keyspace', async () => {
  const redis = await createInMemoryRedis({
    seed: [{ key: 'k', type: 'string', value: 'v' }],
  })
  const reader = redis.connect()
  const writer = redis.connect({ database: 1 })

  assert.strictEqual(await reader.command('GET', 'k'), 'v')
  const popped = reader.command('BLPOP', 'jobs', 0)
  await writer.command('SELECT', 0)
  await writer.command('RPUSH', 'jobs', 'a')
  assert.deepStrictEqual(await popped, ['jobs', 'a'])

  writer.close()
  assert.strictEqual(await reader.command('PING'), 'PONG')
  redis.close()
})

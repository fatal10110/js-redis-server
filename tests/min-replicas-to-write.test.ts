import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  type RedisValue,
} from '../src/internal'
import { resetConfig } from '../src/commands/config'
import { buildClusterNodes } from '../src/cluster'

// #978: min-replicas-to-write where a standalone server cannot show it: a master
// with replicas, and the counters of INFO. The master with replicas was checked
// on redis 7.2.4 and valkey 9.0.0, and what comes first on a cluster node,
// NOREPLICAS or the routing, on all seven versions. The counters come from redis
// 6.2.14, 7.0.15, 7.2.4, 8.0.0 and valkey 9.0.0.
// tests-integration/raw-tcp/min-replicas-to-write.test.ts has the rest.

const PROFILES = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const

const NOREPLICAS = '-NOREPLICAS Not enough good replicas to write.'

type Run = (...args: string[]) => Promise<string>

function show(value: RedisValue): string {
  switch (value.kind) {
    case 'error':
      return `-${value.code ? `${value.code} ` : ''}${value.message}`
    case 'simple-string':
      return `+${value.value}`
    case 'verbatim':
      return value.value.toString()
    case 'bulk-string':
      return value.value === null ? 'nil' : value.value.toString()
    case 'integer':
      return `:${value.value}`
    default:
      return value.kind
  }
}

function connectTo(
  options: ConstructorParameters<typeof ClientSession>[0],
): Run {
  const session = new ClientSession(options)
  return async (...args) => {
    const [name, ...rest] = args.map(arg => Buffer.from(arg))
    return show((await session.execute(name, rest)).value)
  }
}

for (const compatibility of PROFILES) {
  const legacy = compatibility === 'redis-6.2'
  const scripted = legacy ? `-@user_script: 1: ${NOREPLICAS}` : NOREPLICAS

  describe(`min-replicas-to-write (${compatibility})`, () => {
    test('a cluster master counts its replicas', async () => {
      const { nodes } = buildClusterNodes({
        masters: 2,
        replicasPerMaster: 2,
        basePort: 7000,
        compatibility,
        replicaUpdateDelayMs: 0,
      })
      const connect = (index: number) =>
        connectTo({
          server: nodes[index].state,
          executor: nodes[index].executor,
        })
      const master = connect(
        nodes.findIndex(
          ({ state }) =>
            state.nodeRole !== 'replica' &&
            state.clusterTopology.getSlotOwner(0)?.id === state.clusterNode?.id,
        ),
      )
      const replica = connect(
        nodes.findIndex(({ state }) => state.nodeRole === 'replica'),
      )

      // `{06S}` hashes to slot 0.
      const [key, elsewhere] = ['{06S}', 'foo']
      await master('CONFIG', 'SET', 'min-replicas-to-write', '2')
      assert.strictEqual(await master('SET', key, 'v'), '+OK')
      assert.match(
        await master('INFO', 'replication'),
        /\r\nconnected_slaves:2\r\nmin_slaves_good_slaves:2\r\nslave0:/,
      )

      await master('CONFIG', 'SET', 'min-replicas-to-write', '3')
      assert.strictEqual(await master('SET', key, 'v'), NOREPLICAS)
      assert.match(await master('SET', elsewhere, 'v'), /^-MOVED /)
      // A script's write is refused before its key is routed.
      for (const name of [key, elsewhere]) {
        const reply = await master(
          'EVAL',
          `return redis.pcall('set', '${name}', 'v')`,
          '0',
        )
        assert.strictEqual(reply, scripted)
      }

      await replica('CONFIG', 'SET', 'min-replicas-to-write', '1')
      assert.match(await replica('SET', key, 'v'), /^-MOVED /)
      assert.match(await replica('FLUSHALL'), /^-READONLY /)
    })

    test('INFO counts the refusals', async () => {
      const server = new RedisServerState({ compatibility })
      const run = connectTo({
        server,
        executor: createRedisCommandExecutor({ compatibility }),
      })
      await run('CONFIG', 'SET', 'min-replicas-to-write', '1')
      await run('SET', 'k', 'v')
      await run('EVAL', "redis.pcall('set', 'k', 'v') return 1", '0')
      await run('EVAL', "return redis.call('set', 'k', 'v')", '0')

      // 6.2 does not count what it refuses a script.
      const refused = legacy ? 1 : 3
      const stats = await run('INFO', 'everything')
      assert.match(
        stats,
        new RegExp(`errorstat_NOREPLICAS:count=${refused}\r\n`),
      )
      assert.match(
        stats,
        new RegExp(
          `cmdstat_set:calls=0,.*rejected_calls=${refused},failed_calls=0\r\n`,
        ),
      )
    })

    test('a reset puts the defaults back', async () => {
      const server = new RedisServerState({ compatibility })
      const run = connectTo({
        server,
        executor: createRedisCommandExecutor({ compatibility }),
      })
      await run('CONFIG', 'SET', 'min-replicas-to-write', '1')
      await run('CONFIG', 'SET', 'min-replicas-max-lag', '1')
      assert.strictEqual(await run('SET', 'k', 'v'), NOREPLICAS)
      await resetConfig(server)
      assert.strictEqual(await run('SET', 'k', 'v'), '+OK')
      assert.strictEqual(server.minReplicasMaxLag, 10)
    })
  })
}

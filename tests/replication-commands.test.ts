import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  createRedisCommandExecutor,
  RedisServerState,
  type RedisValue,
} from '../src/internal'
import { buildClusterNodes } from '../src/cluster'

// #120, #340: replication as the nodes of a cluster report it. Captured from
// real clusters of a master and its replica: redis 6.2.14, 7.0.15, 7.2.4,
// 7.4.4, 8.0.0 and valkey 8.0.0, 9.0.0; the replies while the replica lags from
// a master whose replica was paused (`docker pause`), on the same versions (7.4.4
// only for blocked clients). The offsets count changes here, and bytes there.

const PROFILES = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const
type Profile = (typeof PROFILES)[number]

const ZEROS = '0'.repeat(40)
const LAG_MS = 200

function show(value: RedisValue): string {
  switch (value.kind) {
    case 'error':
      return `-${value.code} ${value.message}`
    case 'simple-string':
      return `+${value.value}`
    case 'bulk-string':
      return value.value === null ? 'nil' : `"${value.value.toString()}"`
    case 'verbatim':
      return value.value.toString()
    case 'integer':
      return `:${value.value}`
    case 'array':
      return `[${value.items.map(show).join(',')}]`
    case 'map':
      return `{${value.entries.map(pair => pair.map(show).join('=')).join(',')}}`
    case 'null-array':
      return 'nil'
    default:
      return JSON.stringify(value)
  }
}

type Run = (...args: string[]) => Promise<string>

function connectTo(
  node: Pick<
    ConstructorParameters<typeof ClientSession>[0],
    'server' | 'executor' | 'nodeRole'
  >,
): Run {
  const session = new ClientSession(node)
  return async (...args) => {
    const [name, ...rest] = args.map(arg => Buffer.from(arg))
    return show((await session.execute(name, rest)).value)
  }
}

function createCluster(
  compatibility: Profile,
  { replicas = 1, lagMs = 0 } = {},
) {
  const { nodes } = buildClusterNodes({
    masters: 1,
    replicasPerMaster: replicas,
    basePort: 7000,
    compatibility,
    replicaUpdateDelayMs: lagMs,
  })
  const connect = (index: number) =>
    connectTo({
      server: nodes[index].state,
      executor: nodes[index].executor,
      nodeRole: nodes[index].role,
    })
  return {
    onMaster: () => connect(0),
    onReplica: () => connect(1),
  }
}

function createStandalone(compatibility: Profile): Run {
  const server = new RedisServerState({ compatibility })
  return connectTo({
    server,
    executor: createRedisCommandExecutor({ compatibility }),
  })
}

async function infoLines(run: Run): Promise<string[]> {
  return (await run('INFO', 'replication')).trimEnd().split('\r\n')
}

for (const profile of PROFILES) {
  const valkey = profile.startsWith('valkey')
  const before72 = profile === 'redis-6.2' || profile === 'redis-7.0'

  describe(`replication of a cluster shard (${profile})`, () => {
    test('INFO replication', async () => {
      const cluster = createCluster(profile, { replicas: 2 })
      await cluster.onMaster()('SET', 'k', 'v')

      const master = await infoLines(cluster.onMaster())
      const replid = master.find(line => line.startsWith('master_replid:'))
      assert.match(replid ?? '', /^master_replid:[0-9a-f]{40}$/)
      const stream = [
        ...(valkey ? ['replicas_waiting_psync:0'] : []),
        'master_failover_state:no-failover',
        replid,
        `master_replid2:${ZEROS}`,
        'master_repl_offset:1',
        'second_repl_offset:-1',
        'repl_backlog_active:1',
        `repl_backlog_size:${valkey ? 10485760 : 1048576}`,
        'repl_backlog_first_byte_offset:1',
        'repl_backlog_histlen:1',
      ]
      const type = valkey ? ',type=replica' : ''
      assert.deepStrictEqual(master, [
        '# Replication',
        'role:master',
        'connected_slaves:2',
        `slave0:ip=127.0.0.1,port=7001,state=online,offset=1,lag=0${type}`,
        `slave1:ip=127.0.0.1,port=7002,state=online,offset=1,lag=0${type}`,
        ...stream,
      ])
      assert.deepStrictEqual(await infoLines(cluster.onReplica()), [
        '# Replication',
        'role:slave',
        'master_host:127.0.0.1',
        'master_port:7000',
        'master_link_status:up',
        'master_last_io_seconds_ago:0',
        'master_sync_in_progress:0',
        'slave_read_repl_offset:1',
        'slave_repl_offset:1',
        ...(valkey
          ? ['replicas_repl_buffer_size:0', 'replicas_repl_buffer_peak:0']
          : []),
        ...(profile === 'redis-8.0'
          ? [
              'replica_full_sync_buffer_size:0',
              'replica_full_sync_buffer_peak:0',
            ]
          : []),
        'slave_priority:100',
        'slave_read_only:1',
        'replica_announced:1',
        'connected_slaves:0',
        ...stream,
      ])
    })

    test('ROLE', async () => {
      const cluster = createCluster(profile)
      const master = cluster.onMaster()
      assert.strictEqual(
        await master('ROLE'),
        '["master",:0,[["127.0.0.1","7001","0"]]]',
      )
      await master('SET', 'k', 'v')
      await master('GET', 'missing')
      assert.strictEqual(
        await master('ROLE'),
        '["master",:1,[["127.0.0.1","7001","1"]]]',
      )

      const replica = cluster.onReplica()
      const role = '["slave","127.0.0.1",:7000,"connected",:1]'
      assert.strictEqual(await replica('ROLE'), role)
      await replica('MULTI')
      assert.strictEqual(await replica('ROLE'), '+QUEUED')
      assert.strictEqual(await replica('EXEC'), `[${role}]`)
    })

    test('WAIT and WAITAOF are refused on a replica', async () => {
      const replica = createCluster(profile).onReplica()
      const since = valkey ? '' : 'since Redis 4.0 '
      const refusal = `-ERR WAIT cannot be used with replica instances. Please also note that ${since}if a replica is configured to be writable (which is not the default) writes to replicas are just local and are not propagated.`
      assert.strictEqual(await replica('WAIT', '0', '0'), refusal)
      assert.strictEqual(await replica('WAIT', 'a', 'b'), refusal)
      if (before72) return
      assert.strictEqual(
        await replica('WAITAOF', '1', '0', '0'),
        '-ERR WAITAOF cannot be used with replica instances. Please also note that writes to replicas are just local and are not propagated.',
      )
      assert.strictEqual(
        await replica('WAITAOF', 'a', '0', '0'),
        '-ERR value is not an integer or out of range',
      )
    })

    test('WAIT counts the replicas', async () => {
      const master = createCluster(profile, { replicas: 2 }).onMaster()
      await master('SET', 'k', 'v')
      assert.strictEqual(await master('WAIT', '0', '0'), ':2')
      assert.strictEqual(await master('WAIT', '2', '0'), ':2')
      assert.strictEqual(await master('WAIT', '3', '20'), ':2')
    })

    test('WAIT waits for a lagging replica', async () => {
      const cluster = createCluster(profile, { lagMs: LAG_MS })
      const writer = cluster.onMaster()
      const reader = cluster.onMaster()
      const replica = cluster.onReplica()
      await reader('GET', 'k')
      await replica('READONLY')
      await writer('SET', 'k', 'v')

      // A client waits for its own writes; up to 7.0, for what it has seen.
      assert.strictEqual(await writer('WAIT', '1', '5'), ':0')
      assert.strictEqual(await reader('WAIT', '1', '1'), ':1')
      await reader('GET', 'k')
      assert.strictEqual(await reader('WAIT', '1', '1'), before72 ? ':0' : ':1')
      assert.strictEqual(await cluster.onMaster()('WAIT', '1', '1'), ':1')

      assert.strictEqual(await writer('WAIT', '1', '0'), ':1')
      assert.strictEqual(await replica('GET', 'k'), '"v"')
    })

    test('WAIT does not wait for what was written while the client was blocked', async () => {
      const cluster = createCluster(profile, { lagMs: LAG_MS })
      const writer = cluster.onMaster()
      const blockedDuring = async (
        command: string[],
        write: string[],
        clients = 1,
      ) => {
        const waiters = Array.from({ length: clients }, cluster.onMaster)
        for (const waiter of waiters) {
          await waiter('SET', 'own', 'v')
          await waiter('WAIT', '1', '0')
        }
        const replies = waiters.map(waiter => waiter(...command))
        await writer(...write)
        const waits: string[] = []
        for (const [index, waiter] of waiters.entries()) {
          await replies[index]
          waits.push(await waiter('WAIT', '1', '1'))
        }
        assert.strictEqual(await writer('WAIT', '1', '1'), ':0')
        return [await Promise.all(replies), waits]
      }

      assert.deepStrictEqual(
        await blockedDuring(['BLPOP', 'none', '0.02'], ['SET', 'k', 'v']),
        [['nil'], [':1']],
      )
      assert.deepStrictEqual(
        await blockedDuring(['WAIT', '2', '20'], ['SET', 'k', 'v']),
        [[':1'], [':1']],
      )
      // Not even for the pop that served it.
      assert.deepStrictEqual(
        await blockedDuring(['BLPOP', 'q', '0'], ['RPUSH', 'q', 'a', 'b'], 2),
        [
          ['["q","a"]', '["q","b"]'],
          [':1', ':1'],
        ],
      )
      // One that did not have to block is a write like any other.
      await writer('RPUSH', 'q', 'a')
      const popper = cluster.onMaster()
      assert.strictEqual(await popper('BLPOP', 'q', '0'), '["q","a"]')
      assert.strictEqual(await popper('WAIT', '1', '1'), ':0')
    })

    test('WAIT after commands CLIENT PAUSE held back', async () => {
      const cluster = createCluster(profile, { lagMs: LAG_MS })
      const writer = cluster.onMaster()
      const reader = cluster.onMaster()
      await cluster.onMaster()('CLIENT', 'PAUSE', '20', 'ALL')
      const written = writer('SET', 'k', 'v')
      const read = reader('GET', 'k')
      assert.strictEqual(await written, '+OK')
      assert.strictEqual(await read, '"v"')
      assert.strictEqual(await writer('WAIT', '1', '1'), ':0')
      assert.strictEqual(await reader('WAIT', '1', '1'), before72 ? ':0' : ':1')
    })

    test('WAIT inside EXEC does not see the writes of the EXEC', async () => {
      const cluster = createCluster(profile, { lagMs: LAG_MS })
      const run = cluster.onMaster()
      await run('MULTI')
      await run('SET', 'k', 'v')
      await run('WAIT', '1', '0')
      assert.strictEqual(await run('EXEC'), '[+OK,:1]')
      assert.strictEqual(await run('WAIT', '1', '5'), ':0')
    })

    test('WAITAOF goes by the appendonly of each node', async () => {
      if (before72) return
      const cluster = createCluster(profile)
      const master = cluster.onMaster()
      assert.strictEqual(await master('WAITAOF', '0', '1', '0'), '[:0,:1]')
      await master('SET', 'k', 'v')
      assert.strictEqual(await master('WAITAOF', '0', '1', '10'), '[:0,:0]')

      await master('CONFIG', 'SET', 'appendonly', 'yes')
      assert.strictEqual(await master('WAITAOF', '1', '0', '0'), '[:1,:0]')
      await cluster.onReplica()('CONFIG', 'SET', 'appendonly', 'yes')
      assert.strictEqual(await master('WAITAOF', '1', '1', '0'), '[:1,:1]')
    })

    test('CLUSTER SHARDS has the same offsets', async () => {
      if (profile === 'redis-6.2') return
      const cluster = createCluster(profile, { lagMs: LAG_MS })
      const run = cluster.onMaster()
      await run('SET', 'k', 'v')
      const shards = await run('CLUSTER', 'SHARDS')
      assert.deepStrictEqual(
        Array.from(shards.matchAll(/"replication-offset"=:(\d+)/g), m => m[1]),
        ['1', '0'],
      )
    })
  })

  // Not in tests-integration: it would turn a real server into a replica.
  test(`REPLICAOF accepts an address and stays a master (${profile})`, async () => {
    const run = createStandalone(profile)
    assert.strictEqual(await run('REPLICAOF', 'localhost', '6380'), '+OK')
    assert.strictEqual(await run('SLAVEOF', 'localhost', '0'), '+OK')
    assert.strictEqual(
      await run('REPLICAOF', 'localhost', '70000'),
      profile === 'redis-6.2' ? '+OK' : '-ERR Invalid master port',
    )
    assert.strictEqual(await run('ROLE'), '["master",:0,[]]')
    assert.strictEqual(await run('SET', 'k', 'v'), '+OK')
  })
}

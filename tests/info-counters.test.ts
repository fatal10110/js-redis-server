import assert from 'node:assert'
import { describe, test } from 'node:test'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  encodeRedisValue,
  type CompatibilitySpec,
} from '../src/internal'
import { ServerStats, latencyBucket } from '../src/state/server-stats'
import { createByteCluster } from './valkey-cluster'

/**
 * The parts of INFO's counters (#725) that a server shared with other suites
 * cannot show: blocked commands, connections and the limit of error codes.
 * Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server
 * 8.0.0, 9.0.0.
 */
function connect(compatibility: CompatibilitySpec) {
  const server = new RedisServerState({ compatibility })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  return {
    server,
    client: new ClientSession({ server, executor }),
    other: new ClientSession({ server, executor }),
  }
}

async function run(session: ClientSession, ...args: string[]) {
  const [name, ...rest] = args.map(arg => Buffer.from(arg))
  const result = await session.execute(name.toString(), rest)
  return encodeRedisValue(result.value).toString()
}

const settle = () => new Promise(resolve => setImmediate(resolve))

/** `calls,rejected_calls,failed_calls`. */
function calls({ stats }: RedisServerState, name: string): string {
  const { calls, rejectedCalls, failedCalls } = stats.command(name)
  return [calls, rejectedCalls, failedCalls].join(',')
}

describe('INFO counts a blocked command', () => {
  test('as it blocks up to 7.0, once it is served from 7.2', async () => {
    for (const [profile, whileBlocked] of [
      ['redis-6.2', 1],
      ['redis-7.0', 1],
      ['redis-7.2', 0],
      ['valkey-9.0', 0],
    ] as const) {
      const { server, client, other } = connect(profile)
      const blocked = run(client, 'BLPOP', 'q', '0')
      await settle()
      assert.strictEqual(server.stats.commandsProcessed, whileBlocked, profile)
      assert.strictEqual(calls(server, 'blpop'), `${whileBlocked},0,0`)
      // An error of another client meanwhile is not this command's.
      await run(other, 'GET')
      await run(other, 'RPUSH', 'q', 'a')
      await blocked
      assert.strictEqual(server.stats.commandsProcessed, 2, profile)
      assert.strictEqual(calls(server, 'blpop'), '1,0,0', profile)
    }
  })

  test('a timeout has no latency before 7.2', async () => {
    for (const [profile, latencies] of [
      ['redis-7.0', 0],
      ['redis-7.2', 1],
    ] as const) {
      const { server, client } = connect(profile)
      await run(client, 'BLPOP', 'q', '0.01')
      const { latencies: seen } = server.stats.command('blpop')
      assert.strictEqual(seen.size, latencies, profile)
    }
  })

  test('which fails once it is served as failed, except on 6.2', async () => {
    for (const [profile, expected] of [
      ['redis-6.2', '1,0,0'],
      ['redis-7.0', '1,0,1'],
      ['redis-8.0', '1,0,1'],
    ] as const) {
      const { server, client, other } = connect(profile)
      await run(other, 'SET', 'dst', 'string')
      const blocked = run(client, 'BLMOVE', 'q', 'dst', 'LEFT', 'LEFT', '0')
      await settle()
      await run(other, 'RPUSH', 'q', 'a')
      assert.match(await blocked, /^-WRONGTYPE /)
      assert.strictEqual(calls(server, 'blmove'), expected, profile)
      assert.strictEqual(calls(server, 'rpush'), '1,0,0', profile)
      assert.strictEqual(server.stats.errorReplies, 1, profile)
    }
  })

  test('as rejected when the ACL refuses it as it runs again', async () => {
    const { server, client, other } = connect('redis-7.2')
    await run(other, 'ACL', 'SETUSER', 'u', 'on', 'nopass', '+@all', '~*')
    await run(client, 'AUTH', 'u', 'x')
    const blocked = run(client, 'BLPOP', 'q', '0')
    await settle()
    await run(other, 'ACL', 'SETUSER', 'u', 'resetkeys')
    await run(other, 'RPUSH', 'q', 'a')
    assert.match(await blocked, /^-NOPERM /)
    assert.strictEqual(calls(server, 'blpop'), '0,1,0')
    assert.match(
      await run(other, 'INFO', 'errorstats'),
      /errorstat_NOPERM:count=1\r\n/,
    )
  })

  test('CLIENT UNBLOCK charges its error to itself too', async () => {
    const expected: Array<[CompatibilitySpec, string, string]> = [
      // Profile, BLPOP after TIMEOUT, BLPOP after ERROR.
      ['redis-6.2', '1,0,0', '1,0,0'],
      ['redis-7.0', '1,0,1', '1,0,1'],
      ['redis-7.2', '1,0,0', '1,0,1'],
      ['valkey-8.0', '1,0,0', '1,0,1'],
      ['valkey-9.0', '1,0,0', '1,1,0'],
    ]
    for (const [profile, onTimeout, onError] of expected) {
      for (const reason of ['TIMEOUT', 'ERROR']) {
        const { server, client, other } = connect(profile)
        const blocked = run(client, 'BLPOP', 'q', '0')
        await settle()
        await run(other, 'CLIENT', 'UNBLOCK', String(client.clientId), reason)
        await blocked
        const label = `${profile} ${reason}`
        const isError = reason === 'ERROR'
        const unblock = profile === 'redis-6.2' ? 'client' : 'client|unblock'
        assert.strictEqual(
          calls(server, 'blpop'),
          isError ? onError : onTimeout,
          label,
        )
        assert.strictEqual(
          calls(server, unblock),
          isError ? '1,0,1' : '1,0,0',
          label,
        )
        assert.strictEqual(server.stats.errorReplies, isError ? 1 : 0, label)
      }
    }
  })

  test('its key lookups again when it is run again, from 7.2', async () => {
    for (const [profile, hits] of [
      ['redis-7.0', 0],
      ['redis-7.2', 2],
    ] as const) {
      const { server, client, other } = connect(profile)
      const blocked = run(client, 'XREAD', 'BLOCK', '0', 'STREAMS', 's', '$')
      await settle()
      await run(other, 'XADD', 's', '*', 'a', 'b')
      await blocked
      assert.strictEqual(server.stats.keyspaceMisses, 2, profile)
      assert.strictEqual(server.stats.keyspaceHits, hits, profile)
    }
  })
})

test('a redirected command is rejected, one refused by itself failed', async () => {
  const cluster = createByteCluster('redis-8.0', { masters: 2 })
  const [{ state }] = cluster.nodes
  const client = cluster.connect()
  // `foo` hashes to slot 12182, the other node's.
  assert.match(await client('GET foo'), /^-MOVED 12182 /)
  assert.match(await client('SELECT 1'), /^-ERR SELECT is not allowed/)
  await client(['EVAL', "redis.pcall('get', 'foo') return 1", '0'])
  assert.strictEqual(calls(state, 'get'), '0,2,0')
  assert.strictEqual(calls(state, 'select'), '1,0,1')
  assert.strictEqual(calls(state, 'eval'), '1,0,0')
  // A script gets its own error for a redirection.
  assert.deepStrictEqual(state.stats.errorLines(), [
    'errorstat_ERR:count=2',
    'errorstat_MOVED:count=1',
  ])
  cluster.close()
})

test('NOAUTH is an error, and a rejected call of a known command', async () => {
  const server = new RedisServerState({ requirepass: 'pw' })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  const client = new ClientSession({ server, executor })
  await run(client, 'GET', 'k')
  await run(client, 'AUTH', 'bad')
  assert.strictEqual(calls(server, 'get'), '0,1,0')
  assert.strictEqual(calls(server, 'auth'), '1,0,1')
  assert.deepStrictEqual(server.stats.errorLines(), [
    'errorstat_NOAUTH:count=1',
    'errorstat_WRONGPASS:count=1',
  ])
})

test('SCAN with TYPE looks each key up, except on Valkey 8.0+', async () => {
  for (const [profile, hits] of [
    ['redis-8.0', 2],
    ['valkey-8.0', 0],
  ] as const) {
    const { server, client } = connect(profile)
    await run(client, 'MSET', 'a1', '1', 'a2', '2', 'b', '3')
    await run(client, 'SCAN', '0', 'MATCH', 'a*', 'TYPE', 'list')
    assert.strictEqual(server.stats.keyspaceHits, hits, profile)
  }
})

test('total_connections_received counts connections until RESETSTAT', async () => {
  const { server, client } = connect('redis-8.0')
  assert.strictEqual(server.stats.connectionsReceived, 2)
  await run(client, 'CONFIG', 'RESETSTAT')
  assert.match(
    await run(client, 'INFO', 'stats'),
    /\r\ntotal_connections_received:0\r\ntotal_commands_processed:1\r\n/,
  )
})

test('the error codes past 128, per version', () => {
  const lines = (compatibility: CompatibilitySpec) => {
    const { stats } = new RedisServerState({ compatibility })
    const fill = (from: number, to: number) => {
      for (let i = from; i < to; i++) stats.countError(`C${i} x`, true)
    }
    fill(0, 128)
    assert.strictEqual(stats.errorLines().length, 128)
    fill(128, 130)
    stats.countError('ERR x')
    assert.strictEqual(stats.errorReplies, 131)
    return { stats, lines: stats.errorLines() }
  }
  assert.strictEqual(lines('redis-7.2').lines.length, 131)

  const valkey = lines('valkey-8.0').lines
  assert.strictEqual(valkey.length, 130)
  assert.ok(valkey.includes('errorstat_ERRORSTATS_OVERFLOW:count=2'))

  const redis = lines('redis-7.4')
  assert.deepStrictEqual(redis.lines, ['errorstat_ERRORSTATS_DISABLED:count=1'])
  redis.stats.reset()
  redis.stats.countError('ERR x')
  assert.deepStrictEqual(redis.stats.errorLines(), ['errorstat_ERR:count=1'])
})

test('an error code is the first word, within 32 bytes', () => {
  const stats = new ServerStats(new RedisServerState().profile)
  for (const text of [
    'boom',
    'ABCDEFGHIJKLMNOPQRSTUVWXYZ1234 x',
    'ABCDEFGHIJKLMNOPQRSTUVWXYZ12345 x',
    'A:B#c x',
  ]) {
    stats.countError(text)
  }
  assert.deepStrictEqual(stats.errorLines(), [
    'errorstat_A_B_c:count=1',
    'errorstat_ABCDEFGHIJKLMNOPQRSTUVWXYZ1234:count=1',
    'errorstat_ERR:count=2',
  ])
})

test('latencies are reported as Redis rounds them up', () => {
  // `hdr_init(1, 1000000000, 2)`: 1 us is 1.003, 2 us 2.007, 100 us 100.351.
  assert.deepStrictEqual(
    [0, 1, 2, 100, 5_000_000].map(latencyBucket),
    [1, 1003, 2007, 100351, 1002438655],
  )

  const stats = new ServerStats(new RedisServerState().profile)
  stats.command('get').latencies = new Map([
    [1003, 98],
    [2007, 1],
    [100351, 1],
  ])
  assert.deepStrictEqual(stats.latencyLines(), [
    'latency_percentiles_usec_get:p50=1.003,p99=2.007,p99.9=100.351',
  ])
})

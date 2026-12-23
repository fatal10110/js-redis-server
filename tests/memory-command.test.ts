import assert from 'node:assert'
import { describe, test } from 'node:test'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  encodeRedisValue,
} from '../src/internal'

// MEMORY's estimates (#336). The replies' shapes are checked against real
// servers in tests-integration/compatibility/memory-command.test.ts.

function connect(): ClientSession {
  const server = new RedisServerState({ databaseCount: 16 })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  return new ClientSession({ server, executor })
}

async function run(session: ClientSession, ...args: string[]) {
  const [name, ...rest] = args.map(arg => Buffer.from(arg))
  const result = await session.execute(name.toString(), rest)
  return encodeRedisValue(result.value).toString()
}

/** The top-level integers of MEMORY STATS, by field. */
async function stats(session: ClientSession) {
  const reply = await run(session, 'MEMORY', 'STATS')
  return new Map(
    [...reply.matchAll(/\$\d+\r\n([a-z][\w.-]+)\r\n:(-?\d+)\r\n/gi)].map(
      ([, name, value]) => [name, Number(value)],
    ),
  )
}

describe('MEMORY', () => {
  // Probed: redis-server 7.0.15, 7.2.4, 7.4.4, 8.0.0.
  test('USAGE of a string is what Redis 7 and 8 reply', async () => {
    const session = connect()
    for (const [key, value, bytes] of [
      ['7-bytes', 'v', 64],
      ['7-bytes', '12', 56],
      ['7-bytes', 'v'.repeat(44), 104],
      ['7-bytes', 'v'.repeat(45), 112],
      ['7-bytes', 'v'.repeat(1000), 1080],
      ['k'.repeat(40), 'v', 96],
    ] as const) {
      await run(session, 'SET', key, value)
      assert.strictEqual(
        await run(session, 'MEMORY', 'USAGE', key),
        `:${bytes}\r\n`,
        `${key.length} ${value.length}`,
      )
    }
  })

  test('USAGE looks at no more than SAMPLES elements', async () => {
    const session = connect()
    await run(session, 'RPUSH', 'list', 'a', 'a', 'b'.repeat(1000))
    const small = await run(session, 'MEMORY', 'USAGE', 'list', 'SAMPLES', '2')
    const all = await run(session, 'MEMORY', 'USAGE', 'list', 'SAMPLES', '0')
    assert.ok(Number(small.slice(1)) < 200, small)
    assert.ok(Number(all.slice(1)) > 1000, all)
  })

  test('STATS adds up, and follows the keyspace', async () => {
    const session = connect()
    const empty = await stats(session)
    assert.strictEqual(empty.get('keys.count'), 0)
    assert.strictEqual(empty.get('dataset.bytes'), 0)
    assert.strictEqual(
      empty.get('total.allocated'),
      empty.get('startup.allocated'),
    )

    await run(session, 'SET', 'a', 'v'.repeat(1000), 'EX', '100')
    await run(session, 'SELECT', '2')
    await run(session, 'SADD', 'b', 'x', 'y')
    const filled = await stats(session)
    assert.strictEqual(filled.get('keys.count'), 2)
    assert.ok(filled.get('dataset.bytes')! >= 1000)
    assert.strictEqual(
      filled.get('total.allocated'),
      filled.get('overhead.total')! + filled.get('dataset.bytes')!,
    )

    await run(session, 'FLUSHALL')
    assert.deepStrictEqual(await stats(session), empty)
  })

  test('DOCTOR has something to say from 5 MiB', async () => {
    const session = connect()
    const report = () => run(session, 'MEMORY', 'DOCTOR')
    assert.match(await report(), /^\$268\r\nHi Sam, this instance is empty/)
    await run(session, 'SET', 'big', 'v'.repeat(5 * 1024 * 1024))
    assert.match(await report(), /^\$105\r\nHi Sam, I can't find any memory/)
  })
})

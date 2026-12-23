import { afterEach, beforeEach, describe, mock, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  RedisResult,
  RedisServerState,
  RedisValue,
  createRedisCommandExecutor,
  type CompatibilitySpec,
} from '../src/internal'

/**
 * SWAPDB (#339) where the clock and the sweep must be under the test's
 * control: what a WATCH makes of expired keys
 * (redis@7.2.4:src/multi.c touchAllWatchedKeysInDb), and expiry after a swap.
 */
const PROFILES = [
  'redis-6.2',
  'redis-7.0',
  'redis-7.2',
  'redis-7.4',
  'redis-8.0',
  'valkey-8.0',
  'valkey-9.0',
] as const satisfies readonly CompatibilitySpec[]

const KEY = 'watched'
const ABORTED = RedisResult.create(RedisValue.nullArray())
const COMMITTED = RedisResult.create(
  RedisValue.array([RedisValue.simpleString('PONG')]),
)

function open(compatibility: CompatibilitySpec) {
  const server = new RedisServerState({
    compatibility,
    databaseCount: 3,
    activeExpiryIntervalMs: false,
  })
  const executor = createRedisCommandExecutor({ compatibility })
  const client = () => {
    const session = new ClientSession({ server, executor })
    return (name: string, ...args: string[]) =>
      session.execute(
        name,
        args.map(arg => Buffer.from(arg)),
      )
  }
  return { server, client }
}

describe('SWAPDB and expiry (#339)', () => {
  beforeEach(() => mock.timers.enable({ apis: ['Date'], now: 1_000_000 }))
  afterEach(() => mock.timers.reset())

  type Held = 'absent' | 'expired' | 'live'
  const cases: { here: Held; there: Held; aborts: 'always' | '6.2 only' }[] = [
    { here: 'expired', there: 'absent', aborts: '6.2 only' },
    { here: 'expired', there: 'expired', aborts: '6.2 only' },
    { here: 'absent', there: 'expired', aborts: '6.2 only' },
    { here: 'expired', there: 'live', aborts: 'always' },
    { here: 'live', there: 'expired', aborts: 'always' },
  ]

  for (const profile of PROFILES) {
    for (const { here, there, aborts } of cases) {
      test(`${profile}: a watched key ${here} here and ${there} there`, async () => {
        const { client } = open(profile)
        const watcher = client()
        const other = client()
        await other('select', '1')
        for (const [run, held] of [
          [watcher, here],
          [other, there],
        ] as const) {
          if (held === 'absent') continue
          await run('set', KEY, 'v', ...(held === 'live' ? [] : ['PX', '30']))
        }
        mock.timers.tick(40)

        await watcher('watch', KEY)
        await other('swapdb', '0', '1')
        await watcher('multi')
        await watcher('ping')
        assert.deepStrictEqual(
          await watcher('exec'),
          aborts === 'always' || profile === 'redis-6.2' ? ABORTED : COMMITTED,
        )
      })
    }
  }

  test('a sweep removes what expires in the database it was swapped to', async () => {
    const { server, client } = open('redis-8.0')
    const run = client()
    await run('set', 'key', 'v', 'PX', '30')
    await run('hset', 'hash', 'f', '1')
    await run('hpexpire', 'hash', '30', 'FIELDS', '1', 'f')
    await run('swapdb', '0', '2')
    mock.timers.tick(40)

    assert.strictEqual(server.getDatabase(0).sweepExpired(), 0)
    assert.strictEqual(server.getDatabase(2).sweepExpired(), 2)
    assert.strictEqual(server.getDatabase(2).size(), 0)
  })

  test('no mutation event is emitted', async () => {
    const { server, client } = open('redis-8.0')
    const run = client()
    await run('set', 'key', 'v')
    const events: string[] = []
    for (const database of server.databases) {
      database.subscribe(event => events.push(event.type))
    }
    await run('swapdb', '0', '1')
    assert.deepStrictEqual(events, [])
  })
})

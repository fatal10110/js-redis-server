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
 * WATCH and key expiry (#699), with the clock and the sweep under the test's
 * control: a real server's active expiry races these states, so only a unit
 * test can pin the moment between a key's deadline and its removal.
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
  RedisValue.array([RedisValue.simpleString('OK')]),
)

function open(compatibility: CompatibilitySpec) {
  const server = new RedisServerState({
    compatibility,
    databaseCount: 2,
    activeExpiryIntervalMs: false,
  })
  const executor = createRedisCommandExecutor({ compatibility })
  const client = () => {
    const session = new ClientSession({ server, executor })
    const run = (name: string, ...args: string[]) =>
      session.execute(
        name,
        args.map(arg => Buffer.from(arg)),
      )
    /** MULTI, one SET of another key, EXEC. */
    const transaction = async () => {
      await run('multi')
      await run('set', 'other', 'x')
      return run('exec')
    }
    return { session, run, transaction }
  }
  return { server, watcher: client(), other: client() }
}

describe('WATCH and key expiry (#699)', () => {
  beforeEach(() => mock.timers.enable({ apis: ['Date'], now: 1_000_000 }))
  afterEach(() => mock.timers.reset())

  for (const profile of PROFILES) {
    describe(profile, () => {
      // 7.0+ remembers that a key had already expired when WATCH ran.
      const expiredAtWatch = profile === 'redis-6.2' ? ABORTED : COMMITTED

      test('a key that expires after WATCH aborts EXEC before it is removed', async () => {
        const { server, watcher } = open(profile)
        await watcher.run('set', KEY, '1', 'PX', '30')
        await watcher.run('watch', KEY)
        mock.timers.tick(40)

        assert.deepStrictEqual(await watcher.transaction(), ABORTED)
        assert.strictEqual(
          server.getDatabase(0).getString(Buffer.from('other')),
          null,
        )
        // The abort dropped the watch.
        assert.deepStrictEqual(await watcher.transaction(), COMMITTED)
      })

      test('a key that expires between MULTI and EXEC aborts it', async () => {
        const { watcher } = open(profile)
        await watcher.run('set', KEY, '1', 'PX', '30')
        await watcher.run('watch', KEY)
        await watcher.run('multi')
        await watcher.run('set', 'other', 'x')
        mock.timers.tick(40)

        // An expired key is only noticed by EXEC (`isWatchedKeyExpired`).
        assert.strictEqual(watcher.session.isWatchDirty(), false)
        assert.deepStrictEqual(await watcher.run('exec'), ABORTED)
      })

      test('a refused queue still answers EXECABORT', async () => {
        const { watcher } = open(profile)
        await watcher.run('set', KEY, '1', 'PX', '30')
        await watcher.run('watch', KEY)
        await watcher.run('multi')
        await watcher.run('nosuchcommand')
        mock.timers.tick(40)

        assert.deepStrictEqual(
          await watcher.run('exec'),
          RedisResult.error(
            'Transaction discarded because of previous errors.',
            'EXECABORT',
          ),
        )
      })

      test('the watched key is checked in the database it was watched in', async () => {
        const { watcher } = open(profile)
        await watcher.run('set', KEY, '1', 'PX', '30')
        await watcher.run('watch', KEY)
        await watcher.run('select', '1')
        mock.timers.tick(40)
        assert.deepStrictEqual(await watcher.transaction(), ABORTED)
      })

      test('a second WATCH of an expired key keeps the first', async () => {
        const { watcher } = open(profile)
        await watcher.run('set', KEY, '1', 'PX', '30')
        await watcher.run('watch', KEY)
        mock.timers.tick(40)
        await watcher.run('watch', KEY)
        assert.deepStrictEqual(await watcher.transaction(), ABORTED)
      })

      test('UNWATCH forgets an expired key', async () => {
        const { watcher } = open(profile)
        await watcher.run('set', KEY, '1', 'PX', '30')
        await watcher.run('watch', KEY)
        mock.timers.tick(40)
        await watcher.run('unwatch')
        assert.deepStrictEqual(await watcher.transaction(), COMMITTED)
      })

      const removals: [
        name: string,
        remove: (context: ReturnType<typeof open>) => unknown,
      ][] = [
        ['left in place', () => undefined],
        ['removed by a read', ({ other }) => other.run('get', KEY)],
        ['removed by DEL', ({ other }) => other.run('del', KEY)],
        ['removed by the sweep', ({ server }) => server.sweepExpired()],
        ['removed by FLUSHDB', ({ other }) => other.run('flushdb')],
        ['removed by FLUSHALL', ({ other }) => other.run('flushall')],
      ]
      for (const [name, remove] of removals) {
        test(`a key already expired at WATCH, ${name}`, async () => {
          const context = open(profile)
          const { watcher } = context
          await watcher.run('set', KEY, '1', 'PX', '30')
          mock.timers.tick(40)
          await watcher.run('watch', KEY)
          await remove(context)
          assert.deepStrictEqual(await watcher.transaction(), expiredAtWatch)
        })
      }

      test('a write to a key already expired at WATCH aborts EXEC', async () => {
        for (const readFirst of [false, true]) {
          const { watcher, other } = open(profile)
          await watcher.run('set', KEY, '1', 'PX', '30')
          mock.timers.tick(40)
          await watcher.run('watch', KEY)
          if (readFirst) await other.run('get', KEY)
          await other.run('set', KEY, '2')
          assert.deepStrictEqual(await watcher.transaction(), ABORTED)
        }
      })

      for (const flush of ['flushdb', 'flushall']) {
        test(`${flush} dirties only the watched keys that exist`, async () => {
          const { watcher, other } = open(profile)
          await watcher.run('watch', KEY)
          await other.run('set', 'unrelated', '1')
          await other.run(flush)
          assert.deepStrictEqual(await watcher.transaction(), COMMITTED)

          await other.run('set', KEY, '1')
          await watcher.run('watch', KEY)
          await other.run(flush)
          assert.deepStrictEqual(await watcher.transaction(), ABORTED)
        })
      }
    })
  }
})

import { describe, test } from 'node:test'
import assert from 'node:assert'
import { ClientSession, RedisDatabase } from '../src/internal'
import type { CompatibilitySpec } from '../src/internal'
import { createRedisSessionHarness as createHarness } from './core-session-test-helpers'

function buf(command: string): Buffer[] {
  return command.split(' ').map(token => Buffer.from(token))
}

function yieldToEventLoop(): Promise<void> {
  return new Promise(resolve => setImmediate(resolve))
}

describe('blocked commands and the written value (#691)', () => {
  const waiters: Array<[string, string]> = [
    ['blpop k 0', 'rpush k v'],
    ['blmove k d left left 0', 'rpush k v'],
    ['blmpop 0 1 k left', 'rpush k v'],
    ['bzpopmin k 0', 'zadd k 1 v'],
    ['bzmpop 0 1 k min', 'zadd k 1 v'],
    ['xread block 0 streams k $', 'xadd k 1-1 f v'],
  ]
  const profiles: CompatibilitySpec[] = ['redis-7.0', 'redis-8.0']

  for (const compatibility of profiles) {
    for (const [blocking, write] of waiters) {
      // `value` deep-clones the whole collection on first read, so a waiter
      // reading it costs waiters x writes x size.
      test(`${blocking} never reads it (${compatibility})`, async t => {
        const { server, executor, session } = createHarness({ compatibility })
        let reads = 0
        const subscribeKey = RedisDatabase.prototype.subscribeKey
        t.mock.method(
          RedisDatabase.prototype,
          'subscribeKey',
          function (
            this: RedisDatabase,
            ...[key, listener]: Parameters<typeof subscribeKey>
          ) {
            return subscribeKey.call(this, key, event => {
              if (event.type === 'write') {
                Object.defineProperty(event, 'value', {
                  get: () => {
                    reads += 1
                    return undefined
                  },
                })
              }
              listener(event)
            })
          },
        )

        const waiter = new ClientSession({ server, executor })
        const [name, ...args] = buf(blocking)
        const reply = waiter.execute(name, args)
        await yieldToEventLoop()

        // Of another type: does not wake it.
        await session.execute('sadd', buf('k m'))
        await session.execute('del', buf('k'))
        const [command, ...values] = buf(write)
        await session.execute(command, values)

        assert.notStrictEqual((await reply).value.kind, 'error')
        assert.strictEqual(reads, 0)
      })
    }
  }
})

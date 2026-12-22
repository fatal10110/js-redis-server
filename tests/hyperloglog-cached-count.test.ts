import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  RedisResult,
  RedisValue,
  type RedisMutationEvent,
} from '../src/internal'
import { createRedisSessionHarness } from './core-session-test-helpers'

/**
 * A single-key PFCOUNT that recomputes the cardinality stores it in the value
 * and signals the key as modified, without a keyspace notification
 * (redis@7.0.15:src/hyperloglog.c:1291-1310, #699).
 */
describe('PFCOUNT storing the cardinality', () => {
  const args = (...values: string[]) => values.map(value => Buffer.from(value))

  test('writes the key once, and publishes nothing', async () => {
    const { session, server } = createRedisSessionHarness()
    await session.execute(
      'config',
      args('set', 'notify-keyspace-events', 'KEA'),
    )
    await session.execute('pfadd', args('hll', 'a', 'b'))

    const events: RedisMutationEvent['type'][] = []
    const published: string[] = []
    server.getDatabase(0).subscribe(event => events.push(event.type))
    server.pubsubBroker.psubscribe(Buffer.from('*'), message => {
      published.push(message.channel.toString())
    })

    for (let i = 0; i < 2; i++) {
      assert.deepStrictEqual(
        await session.execute('pfcount', args('hll')),
        RedisResult.create(RedisValue.integer(2n)),
      )
    }
    assert.deepStrictEqual(events, ['write'])
    assert.deepStrictEqual(published, [])

    // The listener does hear a command that publishes.
    await session.execute('persist', args('hll'))
    await session.execute('pfadd', args('hll', 'c'))
    assert.strictEqual(published.length, 2)
  })
})

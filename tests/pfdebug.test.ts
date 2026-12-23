import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  createRedisCommandExecutor,
  encodeRedisValue,
  type RedisMutationEvent,
  RedisServerState,
} from '../src/internal'
import { createRedisSessionHarness } from './core-session-test-helpers'

const args = (...values: string[]) => values.map(value => Buffer.from(value))

describe('PFDEBUG', () => {
  /**
   * Real Redis counts the conversion in `server.dirty` and does not signal the
   * key (redis@8.0.0:src/hyperloglog.c:1794-1800, 1859-1866).
   */
  test('propagates a conversion, and publishes nothing', async () => {
    for (const subcommand of ['todense', 'getreg']) {
      const { session, server } = createRedisSessionHarness()
      await session.execute(
        'config',
        args('set', 'notify-keyspace-events', 'KEA'),
      )
      await session.execute('pfadd', args('hll', 'a'))

      const events: RedisMutationEvent['type'][] = []
      const published: string[] = []
      server.getDatabase(0).subscribe(event => {
        events.push(event.type)
        assert.ok(event.type === 'propagate')
        assert.ok(event.value.type === 'string')
        assert.strictEqual(event.value.value.length, 12304)
      })
      server.pubsubBroker.psubscribe(Buffer.from('*'), message => {
        published.push(message.channel.toString())
      })

      await session.execute('pfdebug', args('encoding', 'hll'))
      assert.deepStrictEqual(events, [])
      await session.execute('pfdebug', args(subcommand, 'hll'))
      await session.execute('pfdebug', args(subcommand, 'hll'))
      assert.deepStrictEqual(events, ['propagate'])
      assert.deepStrictEqual(published, [])
    }
  })

  test('keeps the SIMD switch per server, on at first', async () => {
    const first = createRedisSessionHarness()
    const second = createRedisSessionHarness()
    const state = async ({ session, server }: typeof first) => {
      const result = await session.execute('pfdebug', args('simd', '?'))
      const [frame] = result.options?.trailingFrames ?? []
      return encodeRedisValue(frame, {
        version: 2,
        profile: server.profile,
      }).toString()
    }

    assert.strictEqual(await state(first), '+enabled\r\n')
    await first.session.execute('pfdebug', args('simd', 'off'))
    assert.strictEqual(await state(first), '+disabled\r\n')
    assert.strictEqual(await state(second), '+enabled\r\n')
  })

  /** Probed on redis-server 7.0.0 and 7.0.1; no preset is that old. */
  test('takes a fixed number of arguments since Redis 7.0.1', async t => {
    const replies = async (version: string) => {
      const server = new RedisServerState({
        compatibility: { version },
        activeExpiryIntervalMs: false,
      })
      t.after(() => server.close())
      const session = new ClientSession({
        server,
        executor: createRedisCommandExecutor({ compatibility: server.profile }),
      })
      const reply = async (command: string, ...values: string[]) => {
        const { value } = await session.execute(command, args(...values))
        return encodeRedisValue(value, {
          version: 2,
          profile: server.profile,
        }).toString()
      }
      await reply('pfadd', 'hll', 'a')
      const docs = (await reply('command', 'docs', 'pfdebug')).split('\r\n')
      return {
        extra: await reply('pfdebug', 'ENCODING', 'hll', 'x'),
        arity: (await reply('command', 'info', 'pfdebug')).split('\r\n')[4],
        docFlags: docs.slice(docs.indexOf('doc_flags') + 1).slice(0, 2),
        documented: docs.includes('arguments'),
      }
    }

    assert.deepStrictEqual(await replies('7.0.0'), {
      extra: "-ERR Wrong number of arguments for the 'ENCODING' subcommand\r\n",
      arity: ':-3',
      docFlags: ['*1', '+syscmd'],
      documented: false,
    })
    assert.deepStrictEqual(await replies('7.0.1'), {
      extra: "-ERR wrong number of arguments for 'pfdebug' command\r\n",
      arity: ':3',
      docFlags: ['*1', '+syscmd'],
      documented: true,
    })
  })
})

describe('RedisDatabase.set({ propagateOnly })', () => {
  test('emits a propagate event alone, and touches no WATCH', () => {
    const server = new RedisServerState({ activeExpiryIntervalMs: false })
    try {
      const db = server.getDatabase(0)
      const key = Buffer.from('k')
      db.setString(key, Buffer.from('a'))
      const events: string[] = []
      const keyEvents: string[] = []
      db.subscribe(event => events.push(event.type))
      db.subscribeKey(key, event => keyEvents.push(event.type))

      db.setString(key, Buffer.from('b'), { propagateOnly: true })
      assert.deepStrictEqual(db.getString(key), Buffer.from('b'))
      assert.deepStrictEqual(events, ['propagate'])
      assert.deepStrictEqual(keyEvents, [])
    } finally {
      server.close()
    }
  })
})

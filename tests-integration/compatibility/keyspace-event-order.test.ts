import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import {
  RawRedisConnection,
  respText,
  type RespWireValue,
} from '../raw-tcp/raw-connection'

// #813: which event a command publishes for a key it finds expired or missing,
// and when. Captured from redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
// valkey-server 8.0.0, 9.0.0.

const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'
// Valkey stores no key whose deadline is over, so none is left to find expired.
const storesExpired = !activeProfile.startsWith('valkey')

describe(`keyspace event order (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let actor: RawRedisConnection
  let subscriber: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    actor = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber.write(commandFrame('PSUBSCRIBE', '__keyevent@0__:*'))
    await subscriber.readFrame()
  })

  after(async () => {
    actor.close()
    subscriber.close()
    await testRunner.cleanup()
  })

  async function send(...args: string[]): Promise<string> {
    actor.write(commandFrame(...args))
    return (await actor.readRawFrame()).toString()
  }

  /**
   * Run `lines` in one transaction, where no active expiry comes between them.
   * `_k` is a key of this run. Returns their replies and the events of the
   * run's keys, `new` left out where 6.2 has none.
   */
  async function run(...lines: string[]) {
    const suffix = randomKey()
    const sentinel = `sentinel-${suffix}`
    const transaction = [
      `CONFIG SET notify-keyspace-events ${legacy ? 'EAm' : 'EAmn'}`,
      ...lines,
      'CONFIG SET notify-keyspace-events ',
      `PUBLISH __keyevent@0__:done ${sentinel}`,
    ]
    assert.strictEqual(await send('MULTI'), '+OK\r\n')
    for (const line of transaction) {
      const args = line
        .split(' ')
        .map(arg => (/^_[a-z]/.test(arg) ? `${arg.slice(1)}:${suffix}` : arg))
      assert.strictEqual(await send(...args), '+QUEUED\r\n', line)
    }
    actor.write(commandFrame('EXEC'))
    const replies = (await actor.readFrame()) as RespWireValue[]
    const events: string[] = []
    for (;;) {
      const frame = (await subscriber.readFrame()) as RespWireValue[]
      const payload = respText(frame[3])
      if (payload === sentinel) break
      if (!payload.endsWith(suffix)) continue
      const event = respText(frame[2]).slice('__keyevent@0__:'.length)
      events.push(`${event}(${payload.slice(0, -suffix.length - 1)})`)
    }
    return { replies: replies.slice(1, -2), events: events.join(' ') }
  }

  const expected = (events: string) =>
    legacy ? events.replace(/new\(\w+\) ?/g, '').trimEnd() : events

  test(
    'RENAME finds the destination expired before it adds it',
    { skip: !storesExpired },
    async () => {
      const { events } = await run(
        'SET _e v PXAT 1',
        'SET _k v',
        'RENAME _k _e',
        'DEL _e',
      )
      assert.strictEqual(
        events,
        expected(
          'new(e) set(e) expire(e) new(k) set(k) ' +
            'expired(e) new(e) rename_from(k) rename_to(e) del(e)',
        ),
      )
    },
  )

  test(
    'KEYS leaves an expired key out and in place',
    { skip: !storesExpired },
    async () => {
      const { replies, events } = await run(
        'SET _e v PXAT 1',
        'KEYS _e',
        'SET _k v',
        'KEYS _k',
        'EXISTS _e',
        'DEL _k',
      )
      const names = [replies[1], replies[3]] as RespWireValue[][]
      assert.deepStrictEqual(
        names.map(keys => keys.length),
        [0, 1],
      )
      assert.strictEqual(
        events,
        expected(
          'new(e) set(e) expire(e) new(k) set(k) expired(e) keymiss(e) del(k)',
        ),
      )
    },
  )

  test('XGROUP DELCONSUMER of a missing consumer: 6.2 announces it', async () => {
    const { replies, events } = await run(
      'XGROUP CREATE _x g $ MKSTREAM',
      'XGROUP DELCONSUMER _x g nobody',
      'XGROUP DELCONSUMER _x g nobody',
      'DEL _x',
    )
    assert.deepStrictEqual(replies.slice(1, 3).map(Number), [0, 0])
    const deleted = legacy ? 'xgroup-delconsumer(x) xgroup-delconsumer(x) ' : ''
    assert.strictEqual(
      events,
      expected(`new(x) xgroup-create(x) ${deleted}del(x)`),
    )
  })

  test('SET XX GET of a missing key: 6.2 looks nothing up for reading', async () => {
    const missed = legacy ? '' : 'keymiss(k)'
    for (const options of ['XX GET', 'GET XX', 'XX GET EX 10']) {
      assert.strictEqual(
        (await run(`SET _k v ${options}`)).events,
        missed,
        options,
      )
    }
    assert.strictEqual(
      (await run('SET _k v GET', 'SET _k w XX GET', 'DEL _k')).events,
      expected('keymiss(k) new(k) set(k) set(k) del(k)'),
    )
  })

  test('SET XX GET counts the lookup it makes', async () => {
    const { replies } = await run(
      'CONFIG RESETSTAT',
      'SET _k v XX GET',
      'SET _k v',
      'SET _k w XX GET',
      'DEL _k',
      'INFO stats',
    )
    const stats = respText(replies[5])
    assert.match(stats, /keyspace_hits:1\r\n/)
    assert.match(stats, new RegExp(`keyspace_misses:${legacy ? 0 : 1}\r\n`))
  })

  test('SET XX GET of an expired key', { skip: !storesExpired }, async () => {
    const { events } = await run('SET _e v PXAT 1', 'SET _e w XX GET')
    const missed = legacy ? '' : ' keymiss(e)'
    assert.strictEqual(
      events,
      expected(`new(e) set(e) expire(e) expired(e)${missed}`),
    )
  })
})

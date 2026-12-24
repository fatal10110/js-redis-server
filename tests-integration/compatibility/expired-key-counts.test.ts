import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import {
  RawRedisConnection,
  respText,
  type RespWireValue,
} from '../raw-tcp/raw-connection'

// #887: DBSIZE and INFO count a key that expired but is still stored, and leave
// it there. Captured from redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
// valkey-server 8.0.0, 9.0.0. The cluster commands, MEMORY STATS and expired
// hash fields are in tests/expired-key-counts.test.ts.

const testRunner = new TestRunner()
/** A database no other test of this suite uses: the replies cover all of one. */
const DB = '9'
// Valkey stores no key whose deadline is over, so none is left to count.
const storesExpired = !activeProfile.startsWith('valkey')
const subexpiry =
  activeProfile === 'redis-7.4' || activeProfile === 'redis-8.0'
    ? ',subexpiry=0'
    : ''

describe(`expired keys in counts (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let actor: RawRedisConnection
  let subscriber: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    actor = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber.write(commandFrame('PSUBSCRIBE', `__keyevent@${DB}__:*`))
    await subscriber.readFrame()
    assert.strictEqual(await send('SELECT', DB), '+OK\r\n')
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
   * The replies of `commands` on the empty database, in one transaction, where
   * no active expiry comes between them, and the events published by its end.
   */
  async function run(...commands: string[][]) {
    const sentinel = randomKey()
    const transaction = [
      ['FLUSHDB'],
      ['CONFIG', 'SET', 'notify-keyspace-events', 'Ex'],
      ...commands,
      ['CONFIG', 'SET', 'notify-keyspace-events', ''],
      ['PUBLISH', `__keyevent@${DB}__:done`, sentinel],
    ]
    assert.strictEqual(await send('MULTI'), '+OK\r\n')
    for (const command of transaction) {
      assert.strictEqual(await send(...command), '+QUEUED\r\n')
    }
    actor.write(commandFrame('EXEC'))
    const replies = (await actor.readFrame()) as RespWireValue[]
    const events: string[] = []
    for (;;) {
      const frame = (await subscriber.readFrame()) as RespWireValue[]
      const payload = respText(frame[3])
      if (payload === sentinel) break
      events.push(`${respText(frame[2])} ${payload}`)
    }
    return { replies: replies.slice(2, -2), events }
  }

  test('DBSIZE and INFO keyspace count one and leave it', async () => {
    const { replies, events } = await run(
      ['SET', randomKey(), 'v', 'PXAT', '1'],
      ['DBSIZE'],
      ['INFO', 'keyspace'],
      ['DBSIZE'],
    )
    const count = storesExpired ? 1 : 0
    assert.strictEqual(replies[1], count)
    assert.strictEqual(
      respText(replies[2])
        .split('\r\n')
        .find(line => line.startsWith(`db${DB}:`)),
      storesExpired
        ? `db${DB}:keys=1,expires=1,avg_ttl=0${subexpiry}`
        : undefined,
    )
    assert.strictEqual(replies[3], count)
    assert.deepStrictEqual(events, [])
  })

  test(
    'INFO keysizes counts one and leaves it',
    { skip: activeProfile !== 'redis-8.0' },
    async () => {
      const { replies, events } = await run(
        ['SET', randomKey(), 'v', 'PXAT', '1'],
        ['INFO', 'keysizes'],
      )
      assert.match(
        respText(replies[1]),
        new RegExp(`\r\ndb${DB}_distrib_strings_sizes:1=1\r\n`),
      )
      assert.deepStrictEqual(events, [])
    },
  )

  test('RANDOMKEY removes the expired keys it picks', async () => {
    const keys = [randomKey(), randomKey()]
    const { replies, events } = await run(
      ...keys.map(key => ['SET', key, 'v', 'PXAT', '1']),
      ['DBSIZE'],
      ['RANDOMKEY'],
      ['DBSIZE'],
    )
    assert.deepStrictEqual(replies.slice(2), [storesExpired ? 2 : 0, null, 0])
    assert.deepStrictEqual(
      events.sort(),
      storesExpired
        ? keys.map(key => `__keyevent@${DB}__:expired ${key}`).sort()
        : [],
    )
  })
})

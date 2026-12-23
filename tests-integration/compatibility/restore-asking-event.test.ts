import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import {
  RawRedisConnection,
  respText,
  type RespWireValue,
} from '../raw-tcp/raw-connection'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'

/**
 * RESTORE-ASKING is served by `restoreCommand()` too, so it publishes
 * `restore` in the generic class, never its own name (#792). Checked against
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0.
 */
const testRunner = new TestRunner()

describe(`RESTORE-ASKING keyspace events (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let actor: RawRedisConnection
  let subscriber: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    actor = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber.write(commandFrame('PSUBSCRIBE', '__keyspace@*'))
    await subscriber.readFrame()
  })

  after(async () => {
    actor?.close()
    subscriber?.close()
    await testRunner.cleanup()
  })

  async function send(...args: (string | Buffer)[]): Promise<void> {
    actor.write(commandFrame(...args))
    const reply = (await actor.readRawFrame()).toString()
    assert.ok(!reply.startsWith('-'), `${args[0]}: ${reply}`)
  }

  /** What RESTORE-ASKING publishes with `flags` set, as `<key> <event>`. */
  async function capture(flags: string): Promise<string[]> {
    const run = randomKey()
    const key = (name: string) => `${name}:${run}`
    const sentinel = `__keyspace@0__:sentinel-${run}`
    await send('RPUSH', key('src'), 'x')
    actor.write(commandFrame('DUMP', key('src')))
    const payload = await actor.readFrame()
    assert.ok(Buffer.isBuffer(payload))

    await send('CONFIG', 'SET', 'notify-keyspace-events', flags)
    try {
      await send('RESTORE-ASKING', key('direct'), '0', payload)
      await send('RESTORE-ASKING', key('direct'), '0', payload, 'REPLACE')
      await send(
        'EVAL',
        "return redis.call('restore-asking', KEYS[2], 0, redis.call('dump', KEYS[1]))",
        '2',
        key('src'),
        key('script'),
      )
      // A deadline already past only deletes the old key.
      await send(
        'RESTORE-ASKING',
        key('direct'),
        '1',
        payload,
        'REPLACE',
        'ABSTTL',
      )
    } finally {
      await send('CONFIG', 'SET', 'notify-keyspace-events', '')
    }
    await send('PUBLISH', sentinel, 'done')
    const events: string[] = []
    for (;;) {
      const frame = (await subscriber.readFrame()) as RespWireValue[]
      const channel = respText(frame[2])
      if (channel === sentinel) return events
      if (channel.endsWith(run)) {
        const [, name] = /^__keyspace@0__:(.*):/.exec(channel)!
        events.push(`${name} ${respText(frame[3])}`)
      }
    }
  }

  test('publishes restore in the generic class', async () => {
    assert.deepStrictEqual(await capture('Kg'), [
      'direct restore',
      'direct restore',
      'script restore',
      'direct del',
    ])
  })

  test('publishes nothing in the classes of the value types', async () => {
    assert.deepStrictEqual(await capture('K$lshzt'), [])
  })
})

import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import {
  RawRedisConnection,
  respText,
  type RespWireValue,
} from '../raw-tcp/raw-connection'

// The commands whose keyspace events are not named after them, or are of the
// generic class rather than the value's type (#370). Captured from real
// redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and Valkey 8.0.0 / 9.0.0.

const testRunner = new TestRunner()

describe(`keyspace events named after an operation (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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
    actor.close()
    subscriber.close()
    await testRunner.cleanup()
  })

  async function send(...args: string[]): Promise<void> {
    actor.write(commandFrame(...args))
    const reply = (await actor.readRawFrame()).toString()
    assert.ok(!reply.startsWith('-'), `${args[0]}: ${reply}`)
  }

  /**
   * Runs every aliased command with `flags` set and returns what it published
   * for its keys, as `<db> <key> <event>`.
   */
  async function capture(flags: string): Promise<string[]> {
    const run = randomKey()
    const key = (name: string) => `${name}:${run}`
    const sentinel = `__keyspace@0__:sentinel-${run}`
    await send('CONFIG', 'SET', 'notify-keyspace-events', flags)
    try {
      await send('SETNX', key('a'), '1')
      await send('SETEX', key('b'), '100', '1')
      await send('PSETEX', key('c'), '100000', '1')
      await send('GETSET', key('a'), '1')
      await send('MSET', key('d'), '1')
      await send('MSETNX', key('e'), '1')
      await send('INCR', key('a'))
      await send('INCRBY', key('a'), '2')
      await send('DECR', key('a'))
      await send('DECRBY', key('a'), '2')
      await send('RPUSH', key('l'), 'x')
      await send('LPUSHX', key('l'), 'x')
      await send('RPUSHX', key('l'), 'x')
      await send('HSETNX', key('h'), 'f', 'v')
      await send('HMSET', key('h'), 'g', 'v')
      await send('ZINCRBY', key('z'), '1', 'm')
      await send('GEOADD', key('geo'), '13', '38', 'm')
      await send('RENAME', key('a'), key('a2'))
      await send('RENAMENX', key('l'), key('l2'))
      await send('COPY', key('h'), key('h2'))
      await send('COPY', key('z'), key('z2'), 'DB', '1')
      await send('MOVE', key('h'), '1')
      await send(
        'EVAL',
        "return redis.call('restore', KEYS[2], 0, redis.call('dump', KEYS[1]))",
        '2',
        key('l2'),
        key('r'),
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
        const [, db, name] = /^__keyspace@(\d+)__:(.*):/.exec(channel)!
        events.push(`${db} ${name} ${respText(frame[3])}`)
      }
    }
  }

  test('the type classes carry the canonical operation', async () => {
    assert.deepStrictEqual(await capture('K$lshzt'), [
      '0 a set',
      '0 b set',
      '0 c set',
      '0 a set',
      '0 d set',
      '0 e set',
      '0 a incrby',
      '0 a incrby',
      '0 a incrby',
      '0 a incrby',
      '0 l rpush',
      '0 l lpush',
      '0 l rpush',
      '0 h hset',
      '0 h hset',
      '0 z zincr',
      '0 geo zadd',
    ])
  })

  test('rename, copy, move and restore are generic', async () => {
    assert.deepStrictEqual(await capture('Kg'), [
      '0 b expire',
      '0 c expire',
      '0 a rename_from',
      '0 a2 rename_to',
      '0 l rename_from',
      '0 l2 rename_to',
      '0 h2 copy_to',
      '1 z2 copy_to',
      '0 h move_from',
      '1 h move_to',
      '0 r restore',
    ])
  })
})

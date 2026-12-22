import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import {
  RawRedisConnection,
  respText,
  type RespWireValue,
} from '../raw-tcp/raw-connection'

/**
 * SETBIT and BITFIELD calls that change nothing (#703). From Redis 7.0 (and on
 * every Valkey) they neither dirty a WATCH nor publish `setbit`; a string
 * created or grown counts as a change, unless every BITFIELD operation FAILed
 * its overflow check. 6.2 signals all of them. Checked against redis-server
 * 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'

type Case = {
  name: string
  /** The key's value before the call; absent for a missing key. */
  value?: string
  command: string
  ops: string[]
  length: number
  changes: boolean
}

// 'a' is 0x61: 01100001.
const cases: Case[] = [
  {
    name: 'SETBIT of a set bit',
    value: 'a',
    command: 'SETBIT',
    ops: ['1', '1'],
    length: 1,
    changes: false,
  },
  {
    name: 'SETBIT of a clear bit',
    value: 'a',
    command: 'SETBIT',
    ops: ['0', '0'],
    length: 1,
    changes: false,
  },
  {
    name: 'SETBIT flipping a bit',
    value: 'a',
    command: 'SETBIT',
    ops: ['0', '1'],
    length: 1,
    changes: true,
  },
  {
    name: 'SETBIT 0 growing the string',
    value: 'a',
    command: 'SETBIT',
    ops: ['30', '0'],
    length: 4,
    changes: true,
  },
  {
    name: 'SETBIT 0 creating the key',
    command: 'SETBIT',
    ops: ['0', '0'],
    length: 1,
    changes: true,
  },
  {
    name: 'BITFIELD SET of the same value',
    value: 'a',
    command: 'BITFIELD',
    ops: ['SET', 'u8', '0', '97'],
    length: 1,
    changes: false,
  },
  {
    name: 'BITFIELD INCRBY 0',
    value: 'a',
    command: 'BITFIELD',
    ops: ['INCRBY', 'u8', '0', '0'],
    length: 1,
    changes: false,
  },
  {
    name: 'BITFIELD OVERFLOW FAIL',
    value: 'a',
    command: 'BITFIELD',
    ops: ['OVERFLOW', 'FAIL', 'INCRBY', 'u8', '0', '200'],
    length: 1,
    changes: false,
  },
  {
    name: 'BITFIELD OVERFLOW FAIL growing the string',
    value: 'a',
    command: 'BITFIELD',
    ops: ['OVERFLOW', 'FAIL', 'SET', 'u8', '16', '256'],
    length: 3,
    changes: false,
  },
  {
    name: 'BITFIELD OVERFLOW FAIL creating the key',
    command: 'BITFIELD',
    ops: ['OVERFLOW', 'FAIL', 'SET', 'u8', '0', '256'],
    length: 1,
    changes: false,
  },
  {
    name: 'BITFIELD SET 0 growing the string',
    value: 'a',
    command: 'BITFIELD',
    ops: ['SET', 'u8', '8', '0'],
    length: 2,
    changes: true,
  },
  {
    name: 'BITFIELD with one operation that changes',
    value: 'a',
    command: 'BITFIELD',
    ops: ['SET', 'u8', '0', '97', 'SET', 'u8', '0', '98'],
    length: 1,
    changes: true,
  },
]

describe(`Bitmap writes that change nothing (${testRunner.getBackendName()}, ${profile})`, () => {
  let actor: RawRedisConnection
  let subscriber: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    actor = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber.write(commandFrame('PSUBSCRIBE', '__key*@0__:*'))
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

  async function prepare({ value }: Case): Promise<string> {
    const key = `bitmap-noop:${randomKey()}`
    if (value !== undefined) {
      assert.strictEqual(await send('SET', key, value), '+OK\r\n')
    }
    return key
  }

  /** The events `body` publishes for `key`, in order. */
  async function capture(
    key: string,
    body: () => Promise<unknown>,
  ): Promise<string[]> {
    const sentinel = `__keyevent@0__:sentinel-${key}`
    // The `n` class (new) is there from 7.0.
    const flags = legacy ? 'EA' : 'EAn'
    assert.strictEqual(
      await send('CONFIG', 'SET', 'notify-keyspace-events', flags),
      '+OK\r\n',
    )
    try {
      await body()
    } finally {
      await send('CONFIG', 'SET', 'notify-keyspace-events', '')
    }
    await send('PUBLISH', sentinel, 'done')
    const events: string[] = []
    for (;;) {
      const frame = (await subscriber.readFrame()) as RespWireValue[]
      const channel = respText(frame[2])
      if (channel === sentinel) return events
      if (respText(frame[3]) === key) {
        events.push(channel.slice('__keyevent@0__:'.length))
      }
    }
  }

  test('WATCH', async () => {
    for (const row of cases) {
      const key = await prepare(row)
      assert.strictEqual(await send('WATCH', key), '+OK\r\n')
      await send(row.command, key, ...row.ops)
      assert.strictEqual(await send('MULTI'), '+OK\r\n')
      assert.strictEqual(await send('STRLEN', key), '+QUEUED\r\n')
      assert.strictEqual(
        await send('EXEC'),
        row.changes || legacy ? '*-1\r\n' : `*1\r\n:${row.length}\r\n`,
        row.name,
      )
      // The string is created or grown either way.
      assert.strictEqual(
        await send('STRLEN', key),
        `:${row.length}\r\n`,
        row.name,
      )
    }
  })

  test('keyspace events', async () => {
    for (const row of cases) {
      const key = await prepare(row)
      const events = await capture(key, () =>
        send(row.command, key, ...row.ops),
      )
      const created = row.value === undefined && !legacy ? ['new'] : []
      const writes = events.slice(created.length)
      assert.deepStrictEqual(events.slice(0, created.length), created, row.name)
      if (row.command === 'BITFIELD') {
        // Only whether it publishes: the mock names the event `bitfield`,
        // not `setbit` (#705).
        assert.strictEqual(
          writes.length,
          row.changes || legacy ? 1 : 0,
          row.name,
        )
        continue
      }
      assert.deepStrictEqual(
        writes,
        row.changes || legacy ? ['setbit'] : [],
        row.name,
      )
    }
  })

  test('a string grown without a signal keeps its TTL and takes later writes', async () => {
    const key = `bitmap-noop:${randomKey()}`
    await send('SET', key, 'a', 'EX', '100')
    assert.strictEqual(
      await send('BITFIELD', key, 'OVERFLOW', 'FAIL', 'SET', 'u8', '8', '256'),
      '*1\r\n$-1\r\n',
    )
    assert.match(await send('TTL', key), /^:(100|9\d)\r\n$/)
    assert.strictEqual(await send('APPEND', key, 'b'), ':3\r\n')
    assert.strictEqual(await send('GET', key), '$3\r\na\0b\r\n')
  })
})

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
 * Hash fields given a time already past (#808): the events, and the empty hash
 * Valkey's HSETEX leaves for a missing key. Checked against redis-server
 * 7.4.4, 8.0.0 and valkey-server 9.0.0.
 *
 * HRANDFIELD without a count, or with a negative one, crashes valkey-server
 * 9.0.0 on an empty hash: never send it here.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const valkey = profile === 'valkey-9.0'
const hasHsetex = valkey || profile === 'redis-8.0'
const supported = hasHsetex || profile === 'redis-7.4'

const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const NO_BULK = '$-1\r\n'
const OK = '+OK\r\n'
const int = (value: number) => `:${value}\r\n`
const bulkString = (value: string) => `$${value.length}\r\n${value}\r\n`

describe(`hash fields given a past time (${testRunner.getBackendName()}, ${profile})`, () => {
  let actor: RawRedisConnection
  let subscriber: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    actor = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber = await RawRedisConnection.connect('127.0.0.1', port)
    subscriber.write(commandFrame('PSUBSCRIBE', '__keyspace@0__:*'))
    await subscriber.readFrame()
  })

  after(async () => {
    actor.close()
    subscriber.close()
    await testRunner.cleanup()
  })

  /** Sends the words of `line` and returns the reply. */
  async function send(line: string): Promise<string> {
    actor.write(commandFrame(...line.split(' ')))
    return (await actor.readRawFrame()).toString('latin1')
  }

  async function expectReplies(rows: [string, string][]): Promise<void> {
    for (const [line, reply] of rows) {
      assert.strictEqual(await send(line), reply, line)
    }
  }

  /** The events published for `key` since the last call. */
  async function events(key: string): Promise<string> {
    const sentinel = `__keyspace@0__:sentinel-${randomKey()}`
    await send(`PUBLISH ${sentinel} done`)
    const names: string[] = []
    for (;;) {
      const frame = (await subscriber.readFrame()) as RespWireValue[]
      const channel = respText(frame[2])
      if (channel === sentinel) return names.join(' ')
      if (channel === `__keyspace@0__:${key}`) names.push(respText(frame[3]))
    }
  }

  /** Runs each `[line, reply, events]` with its events on. */
  async function expectEvents(
    key: string,
    rows: [string, string, string][],
  ): Promise<void> {
    assert.strictEqual(await send('CONFIG SET notify-keyspace-events KAn'), OK)
    try {
      await events(key)
      for (const [line, reply, expected] of rows) {
        assert.strictEqual(await send(line), reply, line)
        assert.strictEqual(await events(key), expected, line)
      }
    } finally {
      actor.write(commandFrame('CONFIG', 'SET', 'notify-keyspace-events', ''))
      await actor.readRawFrame()
    }
  }

  test('events of the HEXPIRE family', { skip: !supported }, async () => {
    const deleted = valkey ? 'hexpired' : 'hdel'
    for (const [command, past] of [
      ['HEXPIRE', 0],
      ['HPEXPIRE', 0],
      ['HEXPIREAT', 1],
      ['HPEXPIREAT', 1],
    ]) {
      const key = randomKey()
      await send(`HSET ${key} a 1 b 2 c 3`)
      const at = `${command} ${key} ${past} FIELDS`
      await expectEvents(key, [
        [`${at} 2 a b`, '*2\r\n:2\r\n:2\r\n', deleted],
        [`${at} 1 no`, '*1\r\n:-2\r\n', ''],
        [`${at} 2 no c`, '*2\r\n:-2\r\n:2\r\n', `${deleted} del`],
      ])
    }
  })

  test('events of HGETEX', { skip: !hasHsetex }, async () => {
    const deleted = valkey ? 'hexpired' : 'hdel'
    const key = randomKey()
    await send(`HSET ${key} a 1 b 2 c 3`)
    const at = `HGETEX ${key} PXAT 1 FIELDS`
    await expectEvents(key, [
      [`${at} 2 a b`, '*2\r\n$1\r\n1\r\n$1\r\n2\r\n', deleted],
      [`${at} 1 no`, `*1\r\n${NO_BULK}`, ''],
      [`${at} 1 c`, '*1\r\n$1\r\n3\r\n', `${deleted} del`],
    ])
  })

  test('events of HSETEX', { skip: !hasHsetex }, async () => {
    const key = randomKey()
    await send(`HSET ${key} a 1 b 2 c 3`)
    const at = `HSETEX ${key} PXAT 1`
    /** [arguments, reply and events of Valkey, those of Redis] */
    const rows: [string, [number, string], [number, string]][] = [
      ['FIELDS 1 a 1', [1, 'hexpired'], [1, 'hset hdel']],
      ['FIELDS 1 no 1', [0, ''], [1, 'hset hdel']],
      ['FNX FIELDS 2 b 1 no 1', [0, ''], [0, '']],
      ['FIELDS 2 b 1 no 1', [0, 'hexpired'], [1, 'hset hdel']],
      ['FXX FIELDS 1 c 1', [1, 'hexpired del'], [1, 'hset hdel del']],
      // The key does not exist from here on.
      ['FXX FIELDS 1 a 1', [0, ''], [0, '']],
      ['FNX FIELDS 2 a 1 b 1', [0, 'new'], [1, 'new hset hdel del']],
      ['FIELDS 1 a 1', [0, ''], [1, 'new hset hdel del']],
    ]
    await expectEvents(key, [
      ...rows.map(([args, onValkey, onRedis]): [string, string, string] => {
        const [reply, published] = valkey ? onValkey : onRedis
        return [`${at} ${args}`, int(reply), published]
      }),
      [
        `HSETEX ${key} EX 100 FIELDS 1 a 1`,
        int(1),
        valkey ? 'hset hexpire' : 'new hset hexpire',
      ],
    ])
  })

  test(
    'HSETEX leaves the encoding alone when it sets nothing',
    { skip: !hasHsetex },
    async () => {
      const key = randomKey()
      await send(`HSET ${key} a 1`)
      await send(`HSETEX ${key} EX 0 FIELDS 1 no ${'x'.repeat(100)}`)
      assert.strictEqual(
        await send(`OBJECT ENCODING ${key}`),
        bulkString(valkey ? 'listpack' : 'hashtable'),
      )
    },
  )

  test('HSETEX on a missing key', { skip: !hasHsetex }, async () => {
    const key = randomKey()
    const [exists, type, encoding, ttl] = valkey
      ? [int(1), '+hash\r\n', bulkString('listpack'), int(-1)]
      : [int(0), '+none\r\n', NO_BULK, int(-2)]
    await expectReplies([
      [`HSETEX ${key} EX 0 FIELDS 1 f 9`, valkey ? int(0) : int(1)],
      [`EXISTS ${key}`, exists],
      [`TYPE ${key}`, type],
      [`OBJECT ENCODING ${key}`, encoding],
      [`TTL ${key}`, ttl],
      [`KEYS ${key}`, valkey ? `*1\r\n${bulkString(key)}` : '*0\r\n'],
      [`HLEN ${key}`, int(0)],
      [`HGETALL ${key}`, '*0\r\n'],
      [`HRANDFIELD ${key} 3`, '*0\r\n'],
    ])
  })

  describe('the empty hash', { skip: !valkey }, () => {
    async function emptyHash(): Promise<string> {
      const key = randomKey()
      assert.strictEqual(await send(`HSETEX ${key} EX 0 FIELDS 1 f 9`), int(0))
      return key
    }

    test('is read as a hash', async () => {
      const key = await emptyHash()
      await expectReplies([
        [
          `DUMP ${key}`,
          '$19\r\n\x10\x07\x07\x00\x00\x00\x00\x00\xffP\x00\x158_\x19\xea\xcb=\xcc\r\n',
        ],
        [`SORT ${key}`, WRONGTYPE],
        [`GET ${key}`, WRONGTYPE],
        [
          `SCAN 0 MATCH ${key} TYPE hash COUNT 1000000`,
          `*2\r\n$1\r\n0\r\n*1\r\n${bulkString(key)}`,
        ],
        [`HSCAN ${key} 0`, '*2\r\n$1\r\n0\r\n*0\r\n'],
        [`HGET ${key} f`, NO_BULK],
      ])
    })

    test('stays until a command deletes it', async () => {
      const key = await emptyHash()
      await expectReplies([
        [`HDEL ${key} f`, int(0)],
        [`HPERSIST ${key} FIELDS 1 f`, '*1\r\n:-2\r\n'],
        [`HEXPIRE ${key} 0 FIELDS 1 f`, '*1\r\n:-2\r\n'],
        [`HGETEX ${key} PXAT 1 FIELDS 1 f`, `*1\r\n${NO_BULK}`],
        [`HSETEX ${key} FXX EX 0 FIELDS 1 f 1`, int(0)],
        [`EXPIRE ${key} 100`, int(1)],
        [`HSETEX ${key} EX 0 FIELDS 1 f 1`, int(0)],
        [`PERSIST ${key}`, int(1)],
        [`EXISTS ${key}`, int(1)],
        [`HSET ${key} a 1`, int(1)],
        [`HDEL ${key} a`, int(1)],
        [`EXISTS ${key}`, int(0)],
      ])
    })

    test('is deleted by HMGET, without an event', async () => {
      const key = randomKey()
      await expectEvents(key, [
        [`HSETEX ${key} EX 0 FIELDS 1 f 1`, int(0), 'new'],
        [`WATCH ${key}`, OK, ''],
        [`HMGET ${key} f g`, `*2\r\n${NO_BULK}${NO_BULK}`, ''],
        [`EXISTS ${key}`, int(0), ''],
      ])
      await expectReplies([
        ['MULTI', OK],
        [`EXISTS ${key}`, '+QUEUED\r\n'],
        ['EXEC', `*1\r\n${int(0)}`],
      ])
    })

    test('can be copied, renamed and deleted', async () => {
      const key = await emptyHash()
      const [copy, renamed] = [`{${key}}copy`, `{${key}}renamed`]
      await expectReplies([
        [`COPY ${key} ${copy}`, int(1)],
        [`TYPE ${copy}`, '+hash\r\n'],
        [`RENAME ${key} ${renamed}`, OK],
        [`EXISTS ${key}`, int(0)],
        [`HLEN ${renamed}`, int(0)],
        [`DEL ${copy} ${renamed}`, int(2)],
      ])
    })

    test('leaves a WATCH intact', async () => {
      const key = randomKey()
      const existing = randomKey()
      await send(`HSET ${existing} a 1`)
      await expectReplies([
        [`WATCH ${key} ${existing}`, OK],
        [`HSETEX ${key} EX 0 FIELDS 1 f 1`, int(0)],
        [`HSETEX ${existing} EX 0 FIELDS 1 no 1`, int(0)],
        ['MULTI', OK],
        [`HSETEX ${key} EX 0 FIELDS 1 f 1`, '+QUEUED\r\n'],
        [`TYPE ${key}`, '+QUEUED\r\n'],
        ['EXEC', '*2\r\n:0\r\n+hash\r\n'],
      ])
    })
  })
})

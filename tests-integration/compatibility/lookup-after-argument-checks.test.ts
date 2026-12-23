import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import {
  RawRedisConnection,
  respText,
  type RespWireValue,
} from '../raw-tcp/raw-connection'

// #860: a command that refuses an argument before it looks its key up counts
// no keyspace hit or miss and publishes no `keymiss`; one that looks the key up
// first does both. Captured from redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4,
// 8.0.0 and valkey-server 8.0.0, 9.0.0.

const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'
const redisHashTtl = ['redis-7.4', 'redis-8.0'].includes(activeProfile)

/** `K` is the key: first one that exists, then one that does not. */
type Group = {
  name: string
  create: string
  commands: readonly string[]
  /** The commands look the key up before they refuse the argument. */
  lookUpFirst?: boolean
}

const groups: readonly Group[] = [
  {
    name: 'the bounds of a sorted set range',
    create: 'ZADD K 1 a',
    commands: [
      'ZRANGE K a b',
      'ZRANGE K a b BYSCORE',
      'ZRANGE K a b BYLEX',
      'ZREVRANGE K a b',
      'ZRANGEBYSCORE K a b',
      'ZREVRANGEBYSCORE K a b',
      'ZCOUNT K a b',
      'ZRANGEBYLEX K a b',
      'ZREVRANGEBYLEX K a b',
      'ZLEXCOUNT K a b',
      'ZRANGESTORE K:to K a b',
    ],
  },
  {
    name: 'the options of SORT',
    create: 'RPUSH K 1',
    commands: [
      'SORT K LIMIT a b',
      'SORT K FOO',
      ...(legacy ? [] : ['SORT_RO K FOO', 'SORT_RO K STORE K:to']),
    ],
  },
  {
    name: 'the offsets and types of a bitmap command',
    create: 'SET K v',
    commands: [
      'GETBIT K x',
      'BITFIELD K GET u99 0',
      'BITFIELD_RO K GET u99 0',
      'BITFIELD_RO K SET u8 0 1',
    ],
  },
  {
    name: 'the options of COPY',
    create: 'SET K v',
    commands: ['COPY K K:to DB 99', 'COPY K K:to BAD', 'COPY K K'],
  },
  {
    name: 'the count of SRANDMEMBER',
    create: 'SADD K a',
    commands: ['SRANDMEMBER K x'],
  },
  {
    name: 'the unit of GEODIST',
    create: 'GEOADD K 13 38 a',
    commands: ['GEODIST K a b parsec'],
  },
  {
    name: 'the min-idle-time, start and options of XAUTOCLAIM',
    create: 'XADD K 1-1 f v',
    commands: [
      'XAUTOCLAIM K g c x 0',
      'XAUTOCLAIM K g c 0 x',
      'XAUTOCLAIM K g c 0 0 COUNT 0',
      'XAUTOCLAIM K g c 0 0 FOO',
      'XAUTOCLAIM K nogroup c 0 0',
    ],
    lookUpFirst: true,
  },
]

const versionGroups: readonly Group[] = [
  // From 7.0 the arity of a subcommand is checked ahead of the command.
  ...(legacy
    ? [
        {
          name: 'the subcommand of OBJECT',
          create: 'SET K v',
          commands: ['OBJECT FREQ K x', 'OBJECT NOPE K'],
        },
      ]
    : []),
  ...(activeProfile === 'valkey-9.0'
    ? [
        {
          name: 'the options and field count of HGETEX',
          create: 'HSET K f v',
          commands: [
            'HGETEX K FIELDS 2 f',
            'HGETEX K FIELDS x f',
            'HGETEX K EX 10 PERSIST FIELDS 1 f',
          ],
        },
        {
          name: 'the time of HGETEX',
          create: 'HSET K f v',
          commands: ['HGETEX K EX x FIELDS 1 f'],
          lookUpFirst: true,
        },
      ]
    : []),
  ...(redisHashTtl || activeProfile === 'valkey-9.0'
    ? [
        {
          name: 'the field count of HTTL and its family',
          create: 'HSET K f v',
          commands: ['HTTL', 'HPTTL', 'HEXPIRETIME', 'HPEXPIRETIME'].flatMap(
            command => [
              `${command} K FIELDS 0 f`,
              `${command} K FIELDS 2 f`,
              `${command} K FIELDS x f`,
            ],
          ),
          lookUpFirst: redisHashTtl,
        },
      ]
    : []),
]

describe(`lookups of refused commands (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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
   * What `line` does to `key` in one transaction, whose counters no other
   * client of the server can change.
   */
  async function lookups(line: string, key: string) {
    const args = line.split(' ').map(arg => arg.replace(/^K(?=$|:)/, key))
    const sentinel = `sentinel-${randomKey()}`
    const transaction = [
      ['CONFIG', 'SET', 'notify-keyspace-events', 'Em'],
      ['CONFIG', 'RESETSTAT'],
      args,
      ['INFO', 'stats'],
      ['CONFIG', 'SET', 'notify-keyspace-events', ''],
      ['PUBLISH', '__keyevent@0__:done', sentinel],
    ]
    assert.strictEqual(await send('MULTI'), '+OK\r\n')
    for (const command of transaction) {
      assert.strictEqual(await send(...command), '+QUEUED\r\n', line)
    }
    const reply = await send('EXEC')
    assert.match(reply, /^\*6\r\n\+OK\r\n\+OK\r\n-[A-Z]+ /, line)

    let keymiss = 0
    for (;;) {
      const frame = (await subscriber.readFrame()) as RespWireValue[]
      const [channel, payload] = [respText(frame[2]), respText(frame[3])]
      if (payload === sentinel) break
      if (channel === '__keyevent@0__:keymiss' && payload === key) keymiss++
    }
    const count = (name: string) =>
      Number(new RegExp(`${name}:(\\d+)`).exec(reply)?.[1])
    return {
      hits: count('keyspace_hits'),
      misses: count('keyspace_misses'),
      keymiss,
    }
  }

  for (const { name, create, commands, lookUpFirst = false } of [
    ...groups,
    ...versionGroups,
  ]) {
    const order = lookUpFirst ? 'after' : 'before'
    test(`${name} are checked ${order} the lookup`, async () => {
      const key = randomKey()
      const missing = randomKey()
      const seen = lookUpFirst ? 1 : 0
      const created = await send(...create.replace('K', key).split(' '))
      assert.doesNotMatch(created, /^-/)
      for (const line of commands) {
        assert.deepStrictEqual(
          await lookups(line, key),
          { hits: seen, misses: 0, keymiss: 0 },
          `${line}, key exists`,
        )
        assert.deepStrictEqual(
          await lookups(line, missing),
          { hits: 0, misses: seen, keymiss: seen },
          `${line}, key missing`,
        )
      }
      await send('DEL', key)
    })
  }

  test('the argument is refused ahead of the type of the key', async () => {
    const key = randomKey()
    await send('SET', key, 'v')
    assert.match(await send('ZCOUNT', key, 'a', 'b'), /^-ERR min or max/)
    assert.strictEqual(
      await send('XAUTOCLAIM', key, 'g', 'c', 'x', '0'),
      '-ERR Invalid min-idle-time argument for XAUTOCLAIM\r\n',
    )
    assert.match(
      await send('XAUTOCLAIM', key, 'g', 'c', '0', '0'),
      /^-WRONGTYPE /,
    )
    await send('DEL', key)
  })
})

import { afterEach, beforeEach, describe, test } from 'node:test'
import assert from 'node:assert'
import { Resp2SessionAdapter } from '../src/internal'
import { InMemoryTransport } from './in-memory-transport-test-helper'
import { createByteCluster } from './valkey-cluster'

// #846: every count was captured from real one-node clusters, valkey 8.0.0 and
// 9.0.0 (8.1.0 counts as 9.0.0). They are of slot 5061, `bar`'s.

type Command = string | string[]
type Row = [
  name: string,
  setup: Command[],
  commands: Command[],
  bytesOut: number,
  /** What 8.0 counts, when it is not the same. */
  bytesOut80?: number,
]

const evalBar = (script: string): string[] => ['EVAL', script, '1', 'bar']
const SET = ['SADD bar 1 2 3']
const ZSET = ['ZADD bar 1 a 2 b']
const STREAM = [
  'XADD bar 1-1 a 1',
  'XADD bar 2-1 a 1',
  'XADD bar 3-1 a 1',
  'XGROUP CREATE bar g 0',
]
const PENDING = [...STREAM, 'XREADGROUP GROUP g c COUNT 2 STREAMS bar >']
const LIST = ['RPUSH bar a b a']

const RESP2_REPLIES: Row[] = [
  ['SMEMBERS', SET, ['SMEMBERS bar'], 25, 21],
  ['SMEMBERS without the key', [], ['SMEMBERS bar'], 4],
  ['an empty SINTER', [...SET, 'SADD {bar}2 9'], ['SINTER bar {bar}2'], 4, 0],
  ['SINTER with a missing key', SET, ['SINTER bar {bar}x'], 4],
  ['SDIFF', SET, ['SDIFF bar'], 25],
  ['ZRANGEBYSCORE', ZSET, ['ZRANGEBYSCORE bar 1 2 WITHSCORES'], 32, 28],
  ['an empty ZRANGEBYSCORE', ZSET, ['ZRANGEBYSCORE bar 8 9'], 4, 0],
  ['ZRANGEBYSCORE without the key', [], ['ZRANGEBYSCORE bar 8 9'], 4],
  ['an empty ZREVRANGEBYLEX', ZSET, ['ZREVRANGEBYLEX bar [z [x'], 4, 0],
  ['ZRANGE BYSCORE', ZSET, ['ZRANGE bar 2 1 BYSCORE REV'], 18, 14],
  ['ZRANGE BYLEX', ZSET, ['ZRANGE bar - + BYLEX'], 18, 14],
  ['ZRANGE by rank', ZSET, ['ZRANGE bar 0 -1'], 18],
  ['an empty ZRANGE by rank', ZSET, ['ZRANGE bar 5 9'], 4, 0],
  ['ZRANGE without the key', [], ['ZRANGE bar 0 -1'], 4],
  ['XRANGE', STREAM, ['XRANGE bar - +'], 97, 93],
  ['an empty XRANGE', STREAM, ['XRANGE bar 9 9'], 4, 0],
  ['XREAD', STREAM, ['XREAD STREAMS bar 0'], 114, 106],
  ['XREADGROUP', STREAM, ['XREADGROUP GROUP g c STREAMS bar >'], 114, 106],
  ['its history', PENDING, ['XREADGROUP GROUP g c STREAMS bar 0'], 83, 75],
  ['XPENDING', PENDING, ['XPENDING bar g'], 48, 44],
  ['XPENDING of nothing', STREAM, ['XPENDING bar g'], 23],
  ['an empty XPENDING range', PENDING, ['XPENDING bar g 9 9 5'], 4, 0],
  ['XPENDING, COUNT 0', PENDING, ['XPENDING bar g - + 0'], 4, 0],
  ['XPENDING of no consumer', PENDING, ['XPENDING bar g - + 9 zz'], 4],
  ['XCLAIM', PENDING, ['XCLAIM bar g d 0 1-1 2-1'], 66, 62],
  ['XAUTOCLAIM', PENDING, ['XAUTOCLAIM bar g d 0 0'], 83, 70],
  ['XINFO STREAM', PENDING, ['XINFO STREAM bar'], 319],
  ['XINFO STREAM FULL', PENDING, ['XINFO STREAM bar FULL'], 747, 735],
  ['LPOS COUNT', LIST, ['LPOS bar a COUNT 0'], 12, 8],
  ['LPOS COUNT without the key', [], ['LPOS bar a COUNT 0'], 4],
  [
    'LCS IDX',
    ['SET bar abcd', 'SET {bar}2 xbcz'],
    ['LCS bar {bar}2 IDX'],
    62,
    58,
  ],
  [
    'KEYS in EXEC',
    ['SET bar 1'],
    ['MULTI', 'GET bar', 'KEYS z*', 'EXEC'],
    41,
    33,
  ],
  ['SMEMBERS in EXEC', SET, ['MULTI', 'SMEMBERS bar', 'EXEC'], 58, 50],
  ["a script's array", [], [evalBar('return {1,2,3}')], 16, 12],
  ['nested arrays of a script', [], [evalBar('return {1,{2}}')], 16, 8],
  [
    "a script's map",
    [],
    [evalBar('redis.setresp(3) return {map={a=1}}')],
    15,
    11,
  ],
  [
    "a script's set",
    [],
    [evalBar('redis.setresp(3) return {set={a=true}}')],
    11,
    7,
  ],
  [
    "a script's call and its reply",
    SET,
    [evalBar("#!lua\nreturn redis.call('smembers','bar')")],
    50,
    42,
  ],
]

const TRACKING = ['CLIENT TRACKING ON', 'GET bar']
const KEYSPACE = ['SUBSCRIBE __keyspace@0__:bar']
const SHARD = ['SSUBSCRIBE bar']
const SPUBLISH = 'SPUBLISH bar hello'

/** By a RESP3 client that runs `before` first, uncounted; `@` is another's. */
const PUSHES: [
  name: string,
  before: string[],
  commands: Command[],
  bytes: [bytesIn: number, bytesOut: number],
][] = [
  ['its own invalidation', TRACKING, ['SET bar 2'], [29, 39]],
  ['its own in EXEC', TRACKING, ['MULTI', 'SET bar 2', 'EXEC'], [58, 52]],
  [
    'two of its own',
    ['SET {bar}2 1', ...TRACKING, 'GET {bar}2'],
    ['DEL bar {bar}2'],
    [34, 75],
  ],
  [
    'its own by a one-slot script',
    TRACKING,
    [evalBar("#!lua\nredis.call('set','bar','2') return 1")],
    [79, 43],
  ],
  [
    'its own by a script without a slot',
    TRACKING,
    [['EVAL', "redis.call('set','bar','2') return 1", '0']],
    [0, 5],
  ],
  [
    'its own with NOLOOP',
    ['CLIENT TRACKING ON NOLOOP', 'GET bar'],
    ['SET bar 2'],
    [29, 5],
  ],
  [
    'its own without replies',
    TRACKING,
    ['CLIENT REPLY OFF', 'SET bar 2'],
    [29, 34],
  ],
  ["one for another's write", TRACKING, ['@SET bar 2'], [29, 5]],
  [
    'the same, before its next command',
    TRACKING,
    ['@SET bar 2', 'GET bar'],
    [51, 46],
  ],
  [
    'the same, before a command without a slot',
    TRACKING,
    ['@SET bar 2', 'NOSUCH', 'GET bar'],
    [51, 12],
  ],
  [
    'the same, before its EXEC',
    TRACKING,
    ['MULTI', 'GET bar', '@SET bar 2', 'EXEC'],
    [80, 95],
  ],
  ['a keyspace event of its own', KEYSPACE, ['SET bar 2'], [29, 56]],
  [
    'the same in EXEC',
    KEYSPACE,
    ['MULTI', 'SET bar 2', 'GET bar', 'EXEC'],
    [80, 194],
  ],
  ['its own shard message', SHARD, [SPUBLISH], [38, 42]],
  ['the same in EXEC', SHARD, ['MULTI', SPUBLISH, 'EXEC'], [67, 50]],
  [
    'the same between other commands',
    SHARD,
    ['MULTI', 'GET bar', SPUBLISH, 'GET bar', 'EXEC'],
    [111, 86],
  ],
  [
    'two of the same in EXEC',
    SHARD,
    ['MULTI', SPUBLISH, SPUBLISH, 'EXEC'],
    [105, 96],
  ],
  [
    'the same by a script in EXEC',
    SHARD,
    [
      'MULTI',
      'GET bar',
      evalBar("redis.call('spublish','bar','hello') return 1"),
      'EXEC',
    ],
    [104, 64],
  ],
  [
    'the same in EXEC without replies',
    SHARD,
    ['CLIENT REPLY OFF', 'MULTI', 'GET bar', SPUBLISH, 'EXEC'],
    [89, 38],
  ],
  [
    'an invalidation, then a shard message',
    [...SHARD, ...TRACKING],
    ['@SET bar 2', `@${SPUBLISH}`, 'GET bar'],
    [89, 88],
  ],
  [
    'a subscription without replies',
    [],
    ['CLIENT REPLY OFF', 'SSUBSCRIBE bar'],
    [30, 34],
  ],
]

for (const version of ['8.0.0', '8.1.0', '9.0.0']) {
  describe(`CLUSTER SLOT-STATS bytes (valkey ${version})`, () => {
    let cluster: ReturnType<typeof createByteCluster>
    beforeEach(async () => {
      cluster = createByteCluster({ flavor: 'valkey', version })
      const run = cluster.connect()
      await run('CONFIG SET cluster-slot-stats-enabled yes')
      await run('CONFIG SET notify-keyspace-events KEA')
    })
    afterEach(() => cluster.close())

    const usage = () => {
      const { networkBytesIn, networkBytesOut } =
        cluster.nodes[0].state.slotStats.get(5061)
      return [networkBytesIn, networkBytesOut]
    }

    for (const [name, setup, commands, bytesOut, bytesOut80] of RESP2_REPLIES) {
      test(`the reply of ${name}`, async () => {
        const run = cluster.connect()
        for (const command of setup) {
          await run(command)
        }
        await run('CONFIG RESETSTAT')
        for (const command of commands) {
          await run(command)
        }
        const expected =
          version === '8.0.0' ? (bytesOut80 ?? bytesOut) : bytesOut
        assert.strictEqual(usage()[1], expected)
      })
    }

    for (const [name, before, commands, bytes] of PUSHES) {
      test(`the pushes of a client: ${name}`, async () => {
        const [client, other] = [cluster.connect(), cluster.connect()]
        await other('SET bar 1')
        await client('HELLO 3')
        for (const command of before) {
          await client(command)
        }
        await other('CONFIG RESETSTAT')
        for (const command of commands) {
          await (typeof command === 'string' && command.startsWith('@')
            ? other(command.slice(1))
            : client(command))
        }
        assert.deepStrictEqual(usage(), bytes)
      })
    }

    test('an invalidation sent to a REDIRECT client counts for that one', async () => {
      const [client, target] = [cluster.connect(), cluster.connect()]
      await target('HELLO 3')
      const id = (await target('CLIENT ID')).slice(1, -2)
      await client('SET bar 1')
      await client(`CLIENT TRACKING ON REDIRECT ${id}`)
      await client('GET bar')
      await client('CONFIG RESETSTAT')
      await client('SET bar 2')
      assert.deepStrictEqual(usage(), [29, 5])
      await target('GET bar')
      assert.deepStrictEqual(usage(), [51, 46])
    })

    for (const [sent, bytesIn] of [
      ['GET bar\r\n', 9],
      ['  GET    bar  \r\n', 9],
      ['GET "bar"\r\n', 9],
      ['GET bar\n', 9],
      ['*2\r\n$3\r\nGET\r\n$3\r\nbar\r\n', 22],
    ] as const) {
      test(`the request ${JSON.stringify(sent)}`, async () => {
        const transport = new InMemoryTransport()
        const { session } = cluster.connect()
        const running = new Resp2SessionAdapter({ transport, session }).run()
        transport.feed(Buffer.from(sent))
        transport.endRead()
        await running
        assert.strictEqual(transport.getWrittenBuffer().toString(), '$-1\r\n')
        assert.deepStrictEqual(usage(), [bytesIn, 5])
      })
    }
  })
}

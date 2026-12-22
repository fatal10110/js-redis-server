import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import {
  RawRedisConnection,
  respText,
  type RespWireValue,
} from '../raw-tcp/raw-connection'

// The events BITOP, BITFIELD, PFMERGE and ZADD INCR publish, and the keymiss
// events of a multi-key command that fails on one of its keys: only the
// lookups made before the failing one (#705), or before the stream ID it refuses
// (#782). Captured from real redis-server
// 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and Valkey 8.0.0 / 9.0.0.

const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'

const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const INVALID_ID =
  '-ERR Invalid stream ID specified as stream command argument\r\n'
const NO_GROUP =
  "-NOGROUP No such key '{m1}' or consumer group 'g' in XREADGROUP with GROUP option\r\n"
const INVALID_HLL =
  '-WRONGTYPE Key is not a valid HyperLogLog string value.\r\n'

describe(`keyspace event names and keymiss on errors (${testRunner.getBackendName()}, ${profile})`, () => {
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

  async function send(...args: string[]): Promise<string> {
    actor.write(commandFrame(...args))
    return (await actor.readRawFrame()).toString()
  }

  /** The notifications `body` publishes for its keys, as `<key>:<event>`. */
  async function capture(
    flags: string,
    body: (key: (name: string) => string) => Promise<void>,
  ): Promise<string[]> {
    const run = randomKey()
    const key = (name: string) => `${name}:${run}`
    const sentinel = `__keyspace@0__:sentinel-${run}`
    assert.strictEqual(
      await send('CONFIG', 'SET', 'notify-keyspace-events', flags),
      '+OK\r\n',
    )
    try {
      await body(key)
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
        const name = channel.slice('__keyspace@0__:'.length, -run.length - 1)
        events.push(`${name}:${respText(frame[3])}`)
      }
    }
  }

  test('BITOP publishes set, or del for an empty result', async () => {
    const events = await capture('K$g', async key => {
      await send('SET', key('src'), 'a')
      await send('HSET', key('hash'), 'f', 'v')
      assert.strictEqual(
        await send('BITOP', 'NOT', key('dst'), key('src')),
        ':1\r\n',
      )
      assert.strictEqual(
        await send('BITOP', 'OR', key('hash'), key('src'), key('no')),
        ':1\r\n',
      )
      assert.strictEqual(
        await send('BITOP', 'AND', key('dst'), key('no1'), key('no2')),
        ':0\r\n',
      )
    })
    assert.deepStrictEqual(events, [
      'src:set',
      'dst:set',
      'hash:set',
      'dst:del',
    ])
  })

  test('BITFIELD SET and INCRBY publish setbit', async () => {
    const events = await capture('KA', async key => {
      const bitfield = (...ops: string[]) => send('BITFIELD', key('bf'), ...ops)
      assert.strictEqual(await bitfield('SET', 'u8', '0', '1'), '*1\r\n:0\r\n')
      assert.strictEqual(
        await bitfield('INCRBY', 'u8', '0', '1', 'GET', 'u8', '0'),
        '*2\r\n:2\r\n:2\r\n',
      )
      assert.strictEqual(await bitfield('GET', 'u8', '0'), '*1\r\n:2\r\n')
      // Unchanged: 6.2 still announces it.
      assert.strictEqual(await bitfield('SET', 'u8', '0', '2'), '*1\r\n:2\r\n')
    })
    assert.deepStrictEqual(events, Array(legacy ? 3 : 2).fill('bf:setbit'))
  })

  test('PFMERGE publishes pfadd', async () => {
    const events = await capture('KA', async key => {
      await send('PFADD', key('src'), 'a')
      assert.strictEqual(
        await send('PFMERGE', key('dst'), key('src')),
        '+OK\r\n',
      )
      assert.strictEqual(await send('PFMERGE', key('dst')), '+OK\r\n')
      assert.strictEqual(await send('PFMERGE', key('empty')), '+OK\r\n')
    })
    assert.deepStrictEqual(events, [
      'src:pfadd',
      'dst:pfadd',
      'dst:pfadd',
      'empty:pfadd',
    ])
  })

  test('a corrupted HyperLogLog stops the lookups of PFCOUNT and PFMERGE', async () => {
    const corrupted = 'HYLL\x01' + '\0'.repeat(11) + '\x7f'
    const error = '-INVALIDOBJ Corrupted HLL object detected\r\n'
    const events = await capture('Km', async key => {
      const keys = [key('before'), key('hll'), key('after')]
      await send('SET', key('hll'), corrupted)
      assert.strictEqual(await send('PFCOUNT', ...keys), error)
      assert.strictEqual(await send('PFMERGE', ...keys), error)
    })
    assert.deepStrictEqual(events, ['before:keymiss', 'before:keymiss'])
  })

  test('ZADD INCR publishes zincr, a plain ZADD zadd', async () => {
    const events = await capture('KA', async key => {
      const zadd = (...args: string[]) => send('ZADD', key('z'), ...args)
      assert.strictEqual(await zadd('INCR', '1', 'm'), '$1\r\n1\r\n')
      assert.strictEqual(await zadd('CH', 'INCR', '1', 'm'), '$1\r\n2\r\n')
      // No change and a refused update: nothing.
      assert.strictEqual(await zadd('INCR', '0', 'm'), '$1\r\n2\r\n')
      assert.strictEqual(await zadd('NX', 'INCR', '1', 'm'), '$-1\r\n')
      assert.strictEqual(await zadd('5', 'm'), ':0\r\n')
      assert.strictEqual(
        await send('ZINCRBY', key('z'), '1', 'm'),
        '$1\r\n6\r\n',
      )
    })
    assert.deepStrictEqual(events, ['z:zincr', 'z:zincr', 'z:zadd', 'z:zincr'])
  })

  test('the names are the same from EXEC and from a script', async () => {
    const events = await capture('KA', async key => {
      const commands = [
        ['ZADD', key('z'), 'INCR', '1', 'm'],
        ['BITOP', 'NOT', key('d'), key('d')],
        ['PFMERGE', key('h')],
        ['BITFIELD', key('b'), 'INCRBY', 'u8', '0', '1'],
      ]
      await send('SET', key('d'), 'x')
      await send('MULTI')
      for (const command of commands) {
        assert.strictEqual(await send(...command), '+QUEUED\r\n')
      }
      assert.strictEqual(
        await send('EXEC'),
        '*4\r\n$1\r\n1\r\n:1\r\n+OK\r\n*1\r\n:1\r\n',
      )
      const script = `
        redis.pcall('ZADD', KEYS[1], 'INCR', '1', 'm')
        redis.pcall('BITOP', 'NOT', KEYS[2], KEYS[2])
        redis.pcall('PFMERGE', KEYS[3])
        redis.pcall('BITFIELD', KEYS[4], 'INCRBY', 'u8', '0', '1')
        return 1`
      const keys = ['z', 'd', 'h', 'b'].map(key)
      assert.strictEqual(await send('EVAL', script, '4', ...keys), ':1\r\n')
    })
    const published = ['z:zincr', 'd:set', 'h:pfadd', 'b:setbit']
    assert.deepStrictEqual(events, ['d:set', ...published, ...published])
  })

  type Row = {
    command: string
    misses: string[]
    reply?: string
    /** The first profile family with the command, or with these lookups. */
    from7?: 'command' | 'lookups'
  }

  // `k` is a hash, `set`, `zset`, `str` and `hll` hold what they say, `s` is a
  // stream with group `g`, `t` one without; `m1`, `m2` and `m3` are missing.
  const rows: Row[] = [
    { command: 'SINTER k m1', misses: [] },
    { command: 'SINTER m1 m2 k m3', misses: ['m1', 'm2'] },
    { command: 'SINTER set k m1', misses: [] },
    { command: 'SINTER zset m1', misses: [] },
    { command: 'SUNION m1 k m2', misses: ['m1'] },
    { command: 'SDIFF m1 k m2', misses: ['m1'] },
    { command: 'SDIFF k m1', misses: [] },
    { command: 'SINTERCARD 3 m1 k m2', misses: ['m1'], from7: 'command' },
    { command: 'SINTERSTORE d m1 k m2', misses: ['m1'], from7: 'lookups' },
    { command: 'SUNIONSTORE d m1 k m2', misses: ['m1'], from7: 'lookups' },
    { command: 'SDIFFSTORE d m1 k m2', misses: ['m1'], from7: 'lookups' },
    { command: 'SUNIONSTORE d k m1', misses: [] },
    { command: 'ZUNION 3 m1 k m2', misses: ['m1'] },
    { command: 'ZINTER 3 m1 k m2', misses: ['m1'] },
    { command: 'ZDIFF 3 m1 k m2', misses: ['m1'] },
    { command: 'ZUNION 4 set zset k m1', misses: [] },
    { command: 'ZINTERCARD 2 k m1', misses: [], from7: 'command' },
    { command: 'ZUNIONSTORE d 3 m1 k m2', misses: ['m1'], from7: 'lookups' },
    { command: 'ZINTERSTORE d 3 m1 k m2', misses: ['m1'], from7: 'lookups' },
    { command: 'ZDIFFSTORE d 3 m1 k m2', misses: ['m1'], from7: 'lookups' },
    { command: 'BITOP OR d m1 k m2', misses: ['m1'] },
    { command: 'BITOP OR d str k m1', misses: [] },
    { command: 'PFCOUNT m1 k m2', misses: ['m1'] },
    { command: 'PFCOUNT hll k m1', misses: [] },
    { command: 'PFCOUNT m1 str m2', misses: ['m1'], reply: INVALID_HLL },
    { command: 'PFMERGE d k m1', misses: ['d'] },
    { command: 'PFMERGE k m1', misses: [] },
    { command: 'PFMERGE m1 str m2', misses: ['m1'], reply: INVALID_HLL },
    { command: 'XREAD STREAMS m1 k m2 0 0 0', misses: ['m1'] },
    { command: 'XREADGROUP GROUP g c STREAMS k m1 > >', misses: [] },
    { command: 'XREADGROUP GROUP g c STREAMS s k m1 > > >', misses: [] },
    {
      command: 'XREADGROUP GROUP g c STREAMS s t m1 > > >',
      misses: [],
      reply:
        "-NOGROUP No such key '{t}' or consumer group 'g' in XREADGROUP with GROUP option\r\n",
    },
    // XREAD looks the streams up a second time only when it takes every ID.
    { command: 'XREAD STREAMS m1 m2 bad 0', misses: ['m1'], reply: INVALID_ID },
    { command: 'XREAD STREAMS s m1 bad 0', misses: [], reply: INVALID_ID },
    {
      command: 'XREAD STREAMS m1 m2 0 bad',
      misses: ['m1', 'm2'],
      reply: INVALID_ID,
    },
    {
      command: 'XREAD STREAMS m1 s m2 0 bad 0',
      misses: ['m1'],
      reply: INVALID_ID,
    },
    {
      command: 'XREAD BLOCK 10 STREAMS m1 m2 $ bad',
      misses: ['m1', 'm2'],
      reply: INVALID_ID,
    },
    {
      command: 'XREAD STREAMS m1 m2 0 >',
      misses: ['m1', 'm2'],
      reply:
        '-ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.\r\n',
    },
    { command: 'XREAD STREAMS m1 str 0 bad', misses: ['m1'] },
    {
      command: 'XREAD STREAMS m1 m2 0 0',
      misses: ['m1', 'm2', 'm1', 'm2'],
      reply: '*-1\r\n',
    },
    {
      command: 'XREADGROUP GROUP g c STREAMS s m1 bad >',
      misses: [],
      reply: INVALID_ID,
    },
    {
      command: 'XREADGROUP GROUP g c STREAMS s m1 $ >',
      misses: [],
      reply:
        '-ERR The $ ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The $ ID would just return an empty result set.\r\n',
    },
    {
      command: 'XREADGROUP GROUP g c STREAMS s m1 > bad',
      misses: ['m1'],
      reply: NO_GROUP,
    },
    {
      command: 'XREADGROUP GROUP g c STREAMS m1 s bad >',
      misses: ['m1'],
      reply: NO_GROUP,
    },
  ]
  const keyNames = 'k set zset str hll s t d m1 m2 m3'.split(' ')

  for (const { command, misses, reply = WRONGTYPE, from7 } of rows) {
    const skip = legacy && from7 === 'command'
    test(
      `${command} announces ${misses.join(', ') || 'no miss'}`,
      { skip },
      async () => {
        const events = await capture('Km', async key => {
          await send('HSET', key('k'), 'f', 'v')
          await send('SADD', key('set'), 'a')
          await send('ZADD', key('zset'), '1', 'a')
          await send('SET', key('str'), 'x')
          await send('PFADD', key('hll'), 'a')
          await send('XADD', key('t'), '1-1', 'f', 'v')
          await send('XGROUP', 'CREATE', key('s'), 'g', '0', 'MKSTREAM')
          const args = command
            .split(' ')
            .map(arg => (keyNames.includes(arg) ? key(arg) : arg))
          assert.strictEqual(
            await send(...args),
            reply.replace(/\{(\w+)\}/, (_, name) => key(name)),
          )
        })
        assert.deepStrictEqual(
          events,
          legacy && from7 === 'lookups'
            ? []
            : misses.map(name => `${name}:keymiss`),
        )
      },
    )
  }

  test('a failing command announces the same misses from EXEC and a script', async () => {
    const events = await capture('Km', async key => {
      await send('HSET', key('k'), 'f', 'v')
      const args = ['SUNION', key('m1'), key('k'), key('m2')]
      await send('MULTI')
      await send(...args)
      assert.strictEqual(await send('EXEC'), `*1\r\n${WRONGTYPE}`)
      await send(
        'EVAL',
        "redis.pcall('SUNION', KEYS[1], KEYS[2], KEYS[3]) return 1",
        '3',
        ...args.slice(1),
      )
    })
    assert.deepStrictEqual(events, ['m1:keymiss', 'm1:keymiss'])
  })

  test('a refused stream ID announces the same misses from EXEC and a script', async () => {
    const events = await capture('Km', async key => {
      const args = ['STREAMS', key('m1'), key('m2'), 'bad', '0']
      await send('MULTI')
      assert.strictEqual(await send('XREAD', ...args), '+QUEUED\r\n')
      assert.strictEqual(await send('EXEC'), `*1\r\n${INVALID_ID}`)
      assert.strictEqual(
        await send(
          'EVAL',
          "return redis.pcall('XREAD', 'STREAMS', KEYS[1], KEYS[2], 'bad', '0')",
          '2',
          key('m1'),
          key('m2'),
        ),
        INVALID_ID,
      )
    })
    assert.deepStrictEqual(events, ['m1:keymiss', 'm1:keymiss'])
  })
})

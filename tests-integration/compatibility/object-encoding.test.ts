import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * OBJECT ENCODING and REFCOUNT per profile (#117): which encoding a value has
 * depends on the server version, the value and the commands that wrote it.
 *
 * Every expectation follows `REDIS_COMPAT` and was probed on redis-server
 * 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0, so the
 * file runs unchanged against a real server of every profile.
 */
const testRunner = new TestRunner()
const profile = activeProfile

const before72 = profile === 'redis-6.2' || profile === 'redis-7.0'
/** 6.2 has ziplists where 7.0 has listpacks. */
const LISTPACK = profile === 'redis-6.2' ? 'ziplist' : 'listpack'
/** 7.2 holds small lists and sets as listpacks. */
const SMALL_LIST = before72 ? 'quicklist' : 'listpack'
const SMALL_SET = before72 ? 'hashtable' : 'listpack'
/** Valkey 8.1+ embeds the key in the value's object. */
const embedsKey = profile === 'valkey-9.0'

const x = (length: number) => 'x'.repeat(length)

describe(`OBJECT ENCODING (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function send(...args: string[]): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  async function encoding(key: string): Promise<string | null> {
    const reply = await send('OBJECT', 'ENCODING', key)
    if (reply === '$-1\r\n') return null
    const match = /^\$\d+\r\n(\w+)\r\n$/.exec(reply)
    assert.ok(match, reply)
    return match[1]
  }

  /** Runs `commands` on fresh keys (`k`, `k2`: replaced), then checks `k`. */
  async function expectEncoding(
    commands: string[][],
    expected: string | null,
  ): Promise<void> {
    const run = randomKey()
    // Short names: a Valkey 9.0 string shares 64 bytes with its key.
    const names: Record<string, string> = { k: run, k2: `${run}2` }
    for (const command of commands) {
      const reply = await send(...command.map(arg => names[arg] ?? arg))
      assert.ok(!reply.startsWith('-ERR unknown'), reply)
    }
    const label = commands.map(command => command.join(' ').slice(0, 60))
    assert.strictEqual(await encoding(run), expected, label.join('; '))
  }

  test('a string is int, embstr or raw by its value', async () => {
    for (const value of ['0', '123', '-5', '9223372036854775807']) {
      await expectEncoding([['SET', 'k', value]], 'int')
    }
    for (const value of ['', 'abc', '007', '-0', '9223372036854775808']) {
      await expectEncoding([['SET', 'k', value]], 'embstr')
    }
    await expectEncoding([['SET', 'k', x(45)]], 'raw')
  })

  test('the command that wrote a string decides too', async () => {
    const set = ['SET', 'k', '5']
    await expectEncoding([['INCR', 'k']], 'int')
    await expectEncoding([['APPEND', 'k', '1']], 'int')
    await expectEncoding([['MSET', 'k', '5']], 'int')
    await expectEncoding([set, ['GETSET', 'k', 'abc']], 'embstr')
    // Text, although it reads as an integer, until INCR makes it one.
    await expectEncoding([set, ['INCRBYFLOAT', 'k', '1']], 'embstr')
    await expectEncoding([set, ['INCRBYFLOAT', 'k', '1'], ['INCR', 'k']], 'int')
    // Edited in place: raw however short, even when nothing changes.
    await expectEncoding([set, ['APPEND', 'k', '1']], 'raw')
    await expectEncoding([set, ['APPEND', 'k', '']], 'raw')
    await expectEncoding([set, ['SETRANGE', 'k', '0', '7']], 'raw')
    await expectEncoding([['SETRANGE', 'k', '0', '7']], 'raw')
    await expectEncoding([set, ['SETRANGE', 'k', '0', '']], 'int')
    await expectEncoding([set, ['SETBIT', 'k', '0', '0']], 'raw')
    await expectEncoding(
      [set, ['BITFIELD', 'k', 'SET', 'u8', '0', '53']],
      'raw',
    )
    await expectEncoding([set, ['BITFIELD', 'k', 'GET', 'u8', '0']], 'int')
    await expectEncoding([['PFADD', 'k', 'a']], 'raw')
    await expectEncoding(
      [
        ['SET', 'k2', '5'],
        ['BITOP', 'AND', 'k', 'k2', 'k2'],
      ],
      'raw',
    )
    // Written anew.
    await expectEncoding([set, ['APPEND', 'k', '1'], set], 'int')
  })

  test('RENAME and COPY keep the encoding', async () => {
    const raw = [
      ['SET', 'k2', 'abc'],
      ['APPEND', 'k2', 'd'],
    ]
    await expectEncoding([...raw, ['RENAME', 'k2', 'k']], 'raw')
    await expectEncoding([...raw, ['COPY', 'k2', 'k']], 'raw')
    await expectEncoding(
      [
        ['SET', 'k2', '5'],
        ['RENAME', 'k2', 'k'],
      ],
      'int',
    )
  })

  // valkey@9.0.0 object.c:234: object (16), expire time (8), key and value
  // with their sds headers, in up to 64 bytes.
  test('an embstr shares 64 bytes with its key from Valkey 8.1', async () => {
    const tag = randomKey()
    const short = tag.padEnd(10, 'x')
    // 16 + (1 + 1 + length + 1) + (3 + value + 1)
    const fits = 41 - short.length
    const embedded = embedsKey ? 'raw' : 'embstr'
    await send('SET', short, x(fits))
    assert.strictEqual(await encoding(short), 'embstr')
    await send('SET', short, x(fits + 1))
    assert.strictEqual(await encoding(short), embedded)
    // A deadline takes 8 bytes, and PERSIST does not give them back.
    await send('SET', short, x(fits))
    await send('EXPIRE', short, '100')
    assert.strictEqual(await encoding(short), embedded)
    await send('PERSIST', short)
    assert.strictEqual(await encoding(short), embedded)
    // The deadline of the value it replaces counts as well.
    await send('SET', short, 'a', 'EX', '100')
    await send('SET', short, x(fits))
    assert.strictEqual(await encoding(short), embedded)
    // As does a longer name.
    await send('DEL', short)
    await send('SET', short, x(fits))
    await send('RENAME', short, `${short}xx`)
    assert.strictEqual(await encoding(`${short}xx`), embedded)
    const long = `${tag}${x(40)}`
    await send('SET', long, 'abc')
    assert.strictEqual(await encoding(long), embedded)
    await send('SET', long, '12')
    assert.strictEqual(await encoding(long), 'int')
  })

  test('a small hash or sorted set is a ziplist, from 7.0 a listpack', async () => {
    await expectEncoding([['HSET', 'k', 'f', 'v']], LISTPACK)
    await expectEncoding([['HSET', 'k', 'f', x(65)]], 'hashtable')
    await expectEncoding([['ZADD', 'k', '1', 'a']], LISTPACK)
    await expectEncoding([['ZADD', 'k', '1', x(65)]], 'skiplist')
    await expectEncoding([['GEOADD', 'k', '1', '1', 'a']], LISTPACK)
  })

  test(
    'a hash with a field TTL is a listpackex, on Valkey a hashtable',
    {
      skip:
        !['redis-7.4', 'redis-8.0', 'valkey-9.0'].includes(profile) &&
        'no HEXPIRE',
    },
    async () => {
      await expectEncoding(
        [
          ['HSET', 'k', 'f', 'v'],
          ['HEXPIRE', 'k', '100', 'FIELDS', '1', 'f'],
        ],
        profile === 'valkey-9.0' ? 'hashtable' : 'listpackex',
      )
    },
  )

  test('a set is an intset, a listpack from 7.2, or a hashtable', async () => {
    await expectEncoding([['SADD', 'k', '1', '2']], 'intset')
    await expectEncoding([['SADD', 'k', '1', 'a']], SMALL_SET)
    await expectEncoding(
      [
        ['SADD', 'k', '1', 'a'],
        ['SREM', 'k', 'a'],
      ],
      SMALL_SET,
    )
    await expectEncoding([['SADD', 'k', x(65)]], 'hashtable')
  })

  test('a stream is a stream', async () => {
    await expectEncoding([['XADD', 'k', '*', 'f', 'v']], 'stream')
  })

  test('SORT turns a sorted set into a skiplist, even when it fails', async () => {
    const zadd = ['ZADD', 'k', '1', 'a']
    await expectEncoding([zadd], LISTPACK)
    await expectEncoding([zadd, ['SORT', 'k', 'BY', 'nosort']], 'skiplist')
    await expectEncoding([zadd, ['SORT', 'k', 'ALPHA']], 'skiplist')

    const source = randomKey()
    const target = randomKey()
    await send('ZADD', source, '1', 'a')
    assert.strictEqual(
      await send('SORT', source, 'STORE', target),
      "-ERR One or more scores can't be converted into double\r\n",
    )
    assert.strictEqual(await encoding(source), 'skiplist')
    assert.strictEqual(await encoding(target), null)

    await expectEncoding(
      [
        ['SADD', 'k', '2', '1'],
        ['SORT', 'k'],
      ],
      'intset',
    )
    // A sorted set stored anew is small again.
    await expectEncoding(
      [
        ['ZADD', 'k2', '1', 'a'],
        ['SORT', 'k2', 'ALPHA'],
        ['ZUNIONSTORE', 'k', '1', 'k2'],
      ],
      LISTPACK,
    )
    await expectEncoding(
      [
        ['RPUSH', 'k2', '2', '1'],
        ['SORT', 'k2', 'STORE', 'k'],
      ],
      SMALL_LIST,
    )
  })

  test('a small list is a listpack from 7.2', async () => {
    const big = x(3000)
    const three = ['RPUSH', 'k', big, big, big]
    await expectEncoding([['RPUSH', 'k', 'a', '1']], SMALL_LIST)
    await expectEncoding([['RPUSH', 'k', big, big]], SMALL_LIST)
    await expectEncoding([three], 'quicklist')
    await expectEncoding([['RPUSH', 'k', x(9000)]], 'quicklist')
    await expectEncoding(
      [
        ['RPUSH', 'k2', 'a'],
        ['COPY', 'k2', 'k'],
      ],
      SMALL_LIST,
    )
    // Back once one node at half the limit (4096 bytes) is left.
    await expectEncoding([three, ['RPOP', 'k']], 'quicklist')
    await expectEncoding([three, ['LPOP', 'k', '2']], SMALL_LIST)
    await expectEncoding([three, ['LTRIM', 'k', '0', '0']], SMALL_LIST)
    await expectEncoding([three, ['LTRIM', 'k', '1', '2']], 'quicklist')
    await expectEncoding(
      [three, ['LSET', 'k', '0', 'a'], ['LREM', 'k', '-1', big]],
      SMALL_LIST,
    )
    // LINSERT converts before it looks for its pivot.
    await expectEncoding(
      [
        ['RPUSH', 'k', 'a'],
        ['LINSERT', 'k', 'BEFORE', 'none', x(9000)],
      ],
      'quicklist',
    )
    // LSET before it looks at its index, once that is an integer.
    for (const [index, expected] of [
      ['5', 'quicklist'],
      ['-2', 'quicklist'],
      ['x', SMALL_LIST],
    ]) {
      await expectEncoding(
        [
          ['RPUSH', 'k', 'a'],
          ['LSET', 'k', index, x(9000)],
        ],
        expected,
      )
    }
    // LMOVE onto the same list pops, then pushes.
    await expectEncoding(
      [
        ['RPUSH', 'k', 'a'],
        ['LINSERT', 'k', 'BEFORE', 'none', x(9000)],
        ['LMOVE', 'k', 'k', 'LEFT', 'RIGHT'],
      ],
      SMALL_LIST,
    )
  })

  /** Restores what DUMP gives for `source` under a fresh key. */
  async function restored(source: string): Promise<string> {
    const target = randomKey()
    conn.write(commandFrame('DUMP', source))
    const dumped = await conn.readRawFrame()
    const payload = dumped.subarray(dumped.indexOf('\n') + 1, -2)
    conn.write(commandFrame('RESTORE', target, '0', payload))
    assert.strictEqual((await conn.readRawFrame()).toString(), '+OK\r\n')
    return target
  }

  test('RESTORE gives a list the encoding it is dumped with', async () => {
    for (const values of [['a'], [x(3000), x(3000), x(3000)]]) {
      const source = randomKey()
      await send('RPUSH', source, ...values)
      const target = await restored(source)
      assert.strictEqual(await encoding(target), await encoding(source))
    }
  })

  test('RESTORE keeps the short nodes of a quicklist', async () => {
    const source = randomKey()
    await send('RPUSH', source, 'a', x(5000), x(5000), 'b')
    await send('LREM', source, '0', x(5000))
    const target = await restored(source)
    assert.strictEqual(await encoding(source), 'quicklist')
    assert.strictEqual(await encoding(target), 'quicklist')
    assert.strictEqual(
      await send('LRANGE', target, '0', '-1'),
      '*2\r\n$1\r\na\r\n$1\r\nb\r\n',
    )
  })

  test('RESTORE of a skiplist into a listpack makes -0 a 0 from 7.0', async () => {
    const source = randomKey()
    // Too long for a listpack, and still a skiplist without that member.
    await send('ZADD', source, '1', x(65), '-0', 'm')
    await send('ZREM', source, x(65))
    const target = await restored(source)
    assert.strictEqual(await encoding(source), 'skiplist')
    assert.strictEqual(await encoding(target), LISTPACK)
    assert.strictEqual(await send('ZSCORE', source, 'm'), '$2\r\n-0\r\n')
    assert.strictEqual(
      await send('ZSCORE', target, 'm'),
      profile === 'redis-6.2' ? '$2\r\n-0\r\n' : '$1\r\n0\r\n',
    )
  })

  test('a list restored from an old ziplist payload is a quicklist', async () => {
    // RDB version 9, RDB_TYPE_LIST_ZIPLIST: [a, 1].
    const payload = Buffer.from(
      '0a10100000000d000000020000016103f2ff090079da05520b3dac85',
      'hex',
    )
    const key = randomKey()
    conn.write(commandFrame('RESTORE', key, '0', payload))
    assert.strictEqual((await conn.readRawFrame()).toString(), '+OK\r\n')
    assert.strictEqual(await encoding(key), 'quicklist')
    // Until a removal finds it small.
    await send('RPUSH', key, 'b')
    assert.strictEqual(await encoding(key), 'quicklist')
    await send('LPOP', key)
    assert.strictEqual(await encoding(key), SMALL_LIST)
  })

  test('a small integer is a shared object', async () => {
    const refcount = async (...commands: string[][]) => {
      const names: Record<string, string> = { k: randomKey(), k2: randomKey() }
      for (const command of commands) {
        await send(...command.map(arg => names[arg] ?? arg))
      }
      return send('OBJECT', 'REFCOUNT', names.k)
    }
    const shared = embedsKey ? ':1\r\n' : ':2147483647\r\n'
    assert.strictEqual(await refcount(['SET', 'k', '0']), shared)
    assert.strictEqual(await refcount(['SET', 'k', '9999']), shared)
    assert.strictEqual(await refcount(['INCR', 'k']), shared)
    for (const value of ['10000', '-1', 'abc', '007']) {
      assert.strictEqual(await refcount(['SET', 'k', value]), ':1\r\n', value)
    }
    assert.strictEqual(
      await refcount(['SET', 'k2', '5'], ['COPY', 'k2', 'k']),
      ':1\r\n',
    )
    assert.strictEqual(await refcount(['RPUSH', 'k', '1']), ':1\r\n')
  })
})

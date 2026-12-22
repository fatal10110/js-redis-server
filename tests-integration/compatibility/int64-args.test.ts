import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * Integer arguments take the whole int64 range and keep its precision (#704).
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 *
 * - LSET truncates its index to a C int from 7.2; 6.2 / 7.0 keep the long.
 * - LREM refuses a count of -9223372036854775808 from Redis 7.4 / Valkey 8.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'
const pre72 = legacy || profile === 'redis-7.0'
const pre74 = pre72 || profile === 'redis-7.2'

const MAX = '9223372036854775807'
const MIN = '-9223372036854775808'
const PAST_MAX = '9223372036854775808'
const PAST_SAFE = '9007199254740993'

const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const NOT_MIN =
  '-ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807\r\n'
const OUT_OF_RANGE = '-ERR value is out of range\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const NO_KEY = '-ERR no such key\r\n'
const NO_INDEX = '-ERR index out of range\r\n'
const NO_LIMIT = "-ERR LIMIT can't be negative\r\n"
const NO_COUNT = '-ERR count should be greater than 0\r\n'
const NO_NUMKEYS = '-ERR numkeys should be greater than 0\r\n'
const NO_OFFSET = '-ERR bit offset is not an integer or out of range\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const OK = '+OK\r\n'

const bulk = (value: string) => `$${Buffer.byteLength(value)}\r\n${value}\r\n`
const list = (...values: string[]) =>
  `*${values.length}\r\n${values.map(bulk).join('')}`

describe(`int64 arguments (${testRunner.getBackendName()}, ${profile})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    for (const connection of connections) connection.close()
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  /** An array reply of bulk strings in any order (random picks, sets). */
  async function expectMembers(
    conn: RawRedisConnection,
    args: string[],
    expected: string[],
  ): Promise<void> {
    conn.write(commandFrame(...args))
    const reply = (await conn.readRawFrame()).toString()
    const [header, ...rest] = reply.split('\r\n')
    assert.strictEqual(header, `*${expected.length}`, reply)
    const values = rest.filter((_, i) => i % 2 === 1)
    assert.deepStrictEqual(values.sort(), [...expected].sort())
  }

  async function replyOf(
    conn: RawRedisConnection,
    args: string[],
  ): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  test('LRANGE and LTRIM', async () => {
    const conn = await connect()
    const key = randomKey()
    const text = randomKey()
    await send(conn, ['RPUSH', key, 'a', 'b', 'c'])
    await send(conn, ['SET', text, 'v'])

    const all = list('a', 'b', 'c')
    await expectReply(conn, ['LRANGE', key, '0', '9007199254740992'], all)
    await expectReply(conn, ['LRANGE', key, MIN, MAX], all)
    await expectReply(
      conn,
      ['LRANGE', key, '-9223372036854775807', MIN],
      '*0\r\n',
    )
    await expectReply(conn, ['LRANGE', key, MAX, MAX], '*0\r\n')
    await expectReply(conn, ['LRANGE', key, '0', PAST_MAX], NOT_INTEGER)
    await expectReply(conn, ['LRANGE', randomKey(), '0', MAX], '*0\r\n')
    await expectReply(conn, ['LRANGE', text, '0', MAX], WRONGTYPE)

    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('LRANGE', KEYS[1], 0, ARGV[1])", '1'].concat(
        key,
        MAX,
      ),
      all,
    )
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['LRANGE', key, '0', MAX], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*1\r\n${all}`)

    await expectReply(conn, ['LTRIM', key, '1', MAX], OK)
    await expectReply(conn, ['LRANGE', key, '0', '-1'], list('b', 'c'))
    await expectReply(conn, ['LTRIM', key, MIN, MAX], OK)
    await expectReply(conn, ['LRANGE', key, '0', '-1'], list('b', 'c'))
    await expectReply(conn, ['LTRIM', key, '0', PAST_MAX], NOT_INTEGER)
  })

  test('LSET reads the index after the key, as an int from 7.2', async () => {
    const conn = await connect()
    const key = randomKey()
    const text = randomKey()
    await send(conn, ['RPUSH', key, 'a', 'b', 'c'])
    await send(conn, ['SET', text, 'v'])

    await expectReply(conn, ['LSET', randomKey(), MAX, 'x'], NO_KEY)
    await expectReply(conn, ['LSET', randomKey(), 'nope', 'x'], NO_KEY)
    await expectReply(conn, ['LSET', text, 'nope', 'x'], WRONGTYPE)
    await expectReply(conn, ['LSET', key, 'nope', 'x'], NOT_INTEGER)
    await expectReply(conn, ['LSET', key, PAST_MAX, 'x'], NOT_INTEGER)
    await expectReply(conn, ['LSET', key, '3', 'x'], NO_INDEX)

    // MAX truncates to -1, MIN to 0, 2^32 + 1 to 1.
    const wrapped = pre72 ? NO_INDEX : OK
    await expectReply(conn, ['LSET', key, MAX, 'z'], wrapped)
    await expectReply(conn, ['LSET', key, MIN, 'x'], wrapped)
    await expectReply(conn, ['LSET', key, '4294967297', 'y'], wrapped)
    await expectReply(conn, ['LSET', key, '4294967299', 'w'], NO_INDEX)
    await expectReply(
      conn,
      ['LRANGE', key, '0', '-1'],
      pre72 ? list('a', 'b', 'c') : list('x', 'y', 'z'),
    )
    await expectReply(conn, ['LINDEX', key, '4294967296'], '$-1\r\n')
  })

  test('LREM', async () => {
    const conn = await connect()
    const key = randomKey()
    await send(conn, ['RPUSH', key, 'a', 'b', 'a', 'c', 'a'])

    await expectReply(conn, ['LREM', key, PAST_MAX, 'a'], NOT_INTEGER)
    await expectReply(conn, ['LREM', key, MAX, 'zz'], ':0\r\n')
    await expectReply(
      conn,
      ['LREM', randomKey(), MIN, 'a'],
      pre74 ? ':0\r\n' : NOT_MIN,
    )
    await expectReply(conn, ['LREM', key, MIN, 'a'], pre74 ? ':3\r\n' : NOT_MIN)
    await send(conn, ['DEL', key])
    await send(conn, ['RPUSH', key, 'a', 'b', 'a'])
    await expectReply(
      conn,
      ['LREM', key, '-9223372036854775807', 'a'],
      ':2\r\n',
    )
    await expectReply(conn, ['LRANGE', key, '0', '-1'], list('b'))
  })

  test('LMPOP, BLMPOP and ZMPOP COUNT and numkeys', async t => {
    if (legacy) {
      t.skip('not in Redis 6.2')
      return
    }
    const conn = await connect()
    const key = randomKey()
    const zset = randomKey()
    const popped = `*2\r\n${bulk(key)}${list('a', 'b')}`

    await send(conn, ['RPUSH', key, 'a', 'b'])
    await expectReply(
      conn,
      ['LMPOP', '1', key, 'LEFT', 'COUNT', PAST_MAX],
      NO_COUNT,
    )
    await expectReply(
      conn,
      ['LMPOP', '1', key, 'LEFT', 'COUNT', '9007199254740992'],
      popped,
    )
    await send(conn, ['RPUSH', key, 'a', 'b'])
    await expectReply(
      conn,
      ['BLMPOP', '0', '1', key, 'LEFT', 'COUNT', MAX],
      popped,
    )
    await expectReply(conn, ['LMPOP', PAST_SAFE, key, 'LEFT'], SYNTAX)
    await expectReply(conn, ['LMPOP', PAST_MAX, key, 'LEFT'], NO_NUMKEYS)

    await send(conn, ['ZADD', zset, '1', 'a', '2', 'b'])
    await expectReply(
      conn,
      ['ZMPOP', '1', zset, 'MIN', 'COUNT', PAST_MAX],
      NO_COUNT,
    )
    await expectReply(
      conn,
      ['ZMPOP', '1', zset, 'MIN', 'COUNT', MAX],
      `*2\r\n${bulk(zset)}*2\r\n${list('a', '1')}${list('b', '2')}`,
    )
    await expectReply(conn, ['ZMPOP', PAST_SAFE, zset, 'MIN'], SYNTAX)
    await expectReply(conn, ['ZMPOP', PAST_MAX, zset, 'MIN'], NO_NUMKEYS)
  })

  test('sorted set index ranges', async () => {
    const conn = await connect()
    const key = randomKey()
    const dest = randomKey()
    await send(conn, ['ZADD', key, '1', 'a', '2', 'b'])

    await expectReply(conn, ['ZRANGE', key, '0', MAX], list('a', 'b'))
    await expectReply(conn, ['ZRANGE', key, '0', PAST_MAX], NOT_INTEGER)
    await expectReply(conn, ['ZRANGE', key, '00', '1'], NOT_INTEGER)
    await expectReply(conn, ['ZREVRANGE', key, MIN, MAX], list('b', 'a'))
    await expectReply(conn, ['ZREVRANGE', key, '0', PAST_MAX], NOT_INTEGER)
    await expectReply(conn, ['ZRANGESTORE', dest, key, MIN, MAX], ':2\r\n')
    await expectReply(conn, ['ZREMRANGEBYRANK', key, '5', MAX], ':0\r\n')
    await expectReply(
      conn,
      ['ZREMRANGEBYRANK', key, '0', PAST_MAX],
      NOT_INTEGER,
    )
    await expectReply(conn, ['ZREMRANGEBYRANK', key, MIN, MAX], ':2\r\n')
  })

  test('sorted set and set operation numkeys', async () => {
    const conn = await connect()
    const key = randomKey()
    await expectReply(conn, ['ZUNION', MAX, key], SYNTAX)
    await expectReply(conn, ['ZUNION', PAST_MAX, key], NOT_INTEGER)
    await expectReply(
      conn,
      ['ZUNIONSTORE', randomKey(), PAST_SAFE, key],
      SYNTAX,
    )
  })

  test('ZINTERCARD and SINTERCARD numkeys and LIMIT', async t => {
    if (legacy) {
      t.skip('not in Redis 6.2')
      return
    }
    const conn = await connect()
    const zset = randomKey()
    const set = randomKey()
    await send(conn, ['ZADD', zset, '1', 'a', '2', 'b'])
    await send(conn, ['SADD', set, 'a', 'b'])

    await expectReply(conn, ['ZINTERCARD', PAST_SAFE, zset], SYNTAX)
    await expectReply(
      conn,
      ['SINTERCARD', PAST_SAFE, set],
      "-ERR Number of keys can't be greater than number of args\r\n",
    )
    await expectReply(conn, ['SINTERCARD', PAST_MAX, set], NO_NUMKEYS)
    await expectReply(conn, ['SINTERCARD', '1.0', set], NO_NUMKEYS)

    for (const command of [
      ['ZINTERCARD', '1', zset],
      ['SINTERCARD', '1', set],
    ]) {
      await expectReply(conn, [...command, 'LIMIT', MAX], ':2\r\n')
      await expectReply(conn, [...command, 'LIMIT', '1'], ':1\r\n')
      for (const limit of [PAST_MAX, MIN, '1.0', '1e2', '', ' 1']) {
        await expectReply(conn, [...command, 'LIMIT', limit], NO_LIMIT)
      }
    }
  })

  test('SRANDMEMBER, ZRANDMEMBER and HRANDFIELD counts', async () => {
    const conn = await connect()
    const set = randomKey()
    const zset = randomKey()
    const hash = randomKey()
    const missing = randomKey()
    await send(conn, ['SADD', set, 'a', 'b', 'c'])
    await send(conn, ['ZADD', zset, '1', 'a', '2', 'b'])
    await send(conn, ['HSET', hash, 'a', '1', 'b', '2'])

    await expectMembers(conn, ['SRANDMEMBER', set, MAX], ['a', 'b', 'c'])
    await expectMembers(conn, ['ZRANDMEMBER', zset, MAX], ['a', 'b'])
    await expectMembers(conn, ['HRANDFIELD', hash, MAX], ['a', 'b'])

    for (const [command, key] of [
      ['SRANDMEMBER', set],
      ['ZRANDMEMBER', zset],
      ['HRANDFIELD', hash],
    ]) {
      await expectReply(conn, [command, key, MIN], NOT_MIN)
      await expectReply(conn, [command, missing, MIN], NOT_MIN)
      await expectReply(conn, [command, key, PAST_MAX], NOT_INTEGER)
      await expectReply(conn, [command, key, '007'], NOT_INTEGER)
      await expectReply(
        conn,
        [command, missing, '-9223372036854775807'],
        '*0\r\n',
      )
    }

    // Twice the count has to fit a long once the values come along.
    for (const [command, key, option] of [
      ['ZRANDMEMBER', zset, 'WITHSCORES'],
      ['HRANDFIELD', hash, 'WITHVALUES'],
    ]) {
      await expectMembers(
        conn,
        [command, key, '4611686018427387903', option],
        ['a', '1', 'b', '2'],
      )
      for (const count of ['4611686018427387904', '-4611686018427387904']) {
        await expectReply(conn, [command, key, count, option], OUT_OF_RANGE)
        await expectReply(conn, [command, missing, count, option], OUT_OF_RANGE)
      }
      await expectReply(conn, [command, key, MIN, option], NOT_MIN)
      await expectReply(conn, [command, key, MAX, 'nope'], SYNTAX)
    }
  })

  test('BITCOUNT and BITPOS ranges, BITFIELD offsets', async () => {
    const conn = await connect()
    const key = randomKey()
    await send(conn, ['SET', key, 'foobar'])

    await expectReply(conn, ['BITCOUNT', key, '0', MAX], ':26\r\n')
    await expectReply(conn, ['BITCOUNT', key, MIN, MAX], ':26\r\n')
    await expectReply(
      conn,
      ['BITCOUNT', key, '-9223372036854775807', MIN],
      ':0\r\n',
    )
    await expectReply(conn, ['BITCOUNT', key, '0', PAST_MAX], NOT_INTEGER)
    await expectReply(conn, ['BITCOUNT', randomKey(), '0', MAX], ':0\r\n')
    await expectReply(
      conn,
      ['BITCOUNT', key, '0', MAX, 'BIT'],
      legacy ? SYNTAX : ':26\r\n',
    )
    await expectReply(conn, ['BITPOS', key, '1', '0', PAST_SAFE], ':1\r\n')
    await expectReply(conn, ['BITPOS', key, '1', MAX], ':-1\r\n')
    await expectReply(conn, ['BITPOS', key, '1', PAST_MAX], NOT_INTEGER)
    await expectReply(conn, ['GETBIT', key, MAX], NO_OFFSET)
    // `#<n>` times the type width wraps as an int64: 2^61 * 8 is offset 0.
    await expectReply(
      conn,
      ['BITFIELD', key, 'GET', 'u8', '#2305843009213693952'],
      '*1\r\n:102\r\n',
    )
    await expectReply(
      conn,
      ['BITFIELD', key, 'GET', 'u8', `#${MAX}`],
      NO_OFFSET,
    )
  })

  test('GEOSEARCH, GEORADIUS and SCAN COUNT', async () => {
    const conn = await connect()
    const key = randomKey()
    const set = randomKey()
    await send(conn, ['GEOADD', key, '13', '38', 'p'])
    await send(conn, ['SADD', set, 'a'])

    const search = ['GEOSEARCH', key, 'FROMLONLAT', '13', '38']
    const byRadius = [...search, 'BYRADIUS', '10', 'km', 'COUNT']
    await expectReply(conn, [...byRadius, MAX], list('p'))
    await expectReply(conn, [...byRadius, PAST_MAX], NOT_INTEGER)
    await expectReply(
      conn,
      ['GEORADIUS', key, '13', '38', '10', 'km', 'COUNT', MAX],
      list('p'),
    )

    const page = `*2\r\n${bulk('0')}${list('a')}`
    await expectReply(conn, ['SSCAN', set, '0', 'COUNT', PAST_SAFE], page)
    await expectReply(conn, ['SSCAN', set, '0', 'COUNT', PAST_MAX], NOT_INTEGER)
    await expectReply(conn, ['SSCAN', set, '0', 'COUNT', '007'], NOT_INTEGER)
    await expectReply(conn, ['SSCAN', set, '0', 'COUNT', MIN], SYNTAX)
  })

  test('XRANGE, XREAD and XPENDING counts', async () => {
    const conn = await connect()
    const key = randomKey()
    await send(conn, ['XADD', key, '1-1', 'f', 'v'])
    await send(conn, ['XGROUP', 'CREATE', key, 'g', '0'])
    await send(conn, ['XREADGROUP', 'GROUP', 'g', 'c', 'STREAMS', key, '>'])
    const entries = `*1\r\n*2\r\n${bulk('1-1')}${list('f', 'v')}`

    for (const range of [
      ['XRANGE', key, '-', '+', 'COUNT'],
      ['XREVRANGE', key, '+', '-', 'COUNT'],
    ]) {
      await expectReply(conn, [...range, MAX], entries)
      for (const count of ['0', '-1', MIN]) {
        await expectReply(conn, [...range, count], '*-1\r\n')
      }
      for (const count of [PAST_MAX, '1.0', '01', '']) {
        await expectReply(conn, [...range, count], NOT_INTEGER)
      }
    }
    await expectReply(
      conn,
      ['XRANGE', randomKey(), '-', '+', 'COUNT', '0'],
      '*0\r\n',
    )
    await expectReply(
      conn,
      ['XREAD', 'COUNT', PAST_MAX, 'STREAMS', key, '0'],
      NOT_INTEGER,
    )

    const pending = ['XPENDING', key, 'g']
    for (const args of [
      ['-', '+', MAX],
      ['IDLE', '-1', '-', '+', '10'],
      ['IDLE', MIN, '-', '+', '10'],
    ]) {
      const reply = await replyOf(conn, [...pending, ...args])
      assert.match(
        reply,
        /^\*1\r\n\*4\r\n\$3\r\n1-1\r\n\$1\r\nc\r\n:\d+\r\n:1\r\n$/,
      )
    }
    await expectReply(conn, [...pending, 'IDLE', MAX, '-', '+', '10'], '*0\r\n')
    for (const count of ['0', '-1', MIN]) {
      await expectReply(conn, [...pending, '-', '+', count], '*0\r\n')
    }
    for (const count of [PAST_MAX, '007']) {
      await expectReply(conn, [...pending, '-', '+', count], NOT_INTEGER)
    }
    await expectReply(
      conn,
      [...pending, 'IDLE', PAST_MAX, '-', '+', '1'],
      NOT_INTEGER,
    )
  })

  test('XTRIM LIMIT', async () => {
    const conn = await connect()
    const key = randomKey()
    await send(conn, ['XADD', key, '1-1', 'f', 'v'])
    const trim = ['XTRIM', key, 'MAXLEN', '~', '5', 'LIMIT']
    await expectReply(conn, [...trim, MAX], ':0\r\n')
    for (const limit of [PAST_MAX, '-9223372036854775809', '007']) {
      await expectReply(conn, [...trim, limit], NOT_INTEGER)
    }
    await expectReply(
      conn,
      [...trim, MIN],
      '-ERR The LIMIT argument must be >= 0.\r\n',
    )
  })

  test('XSETID ENTRIESADDED', async t => {
    if (legacy) {
      t.skip('6.2 takes no options')
      return
    }
    const conn = await connect()
    const key = randomKey()
    await send(conn, ['XADD', key, '1-1', 'f', 'v'])
    const setId = (added: string) =>
      ['XSETID', key, '2-0', 'ENTRIESADDED', added].concat(
        'MAXDELETEDID',
        '0-0',
      )
    await expectReply(conn, setId('007'), NOT_INTEGER)
    await expectReply(conn, setId(PAST_MAX), NOT_INTEGER)
    await expectReply(
      conn,
      setId('-1'),
      '-ERR entries_added must be positive\r\n',
    )
    await expectReply(conn, setId(MAX), OK)
  })

  test('XCLAIM RETRYCOUNT keeps an exact delivery counter', async () => {
    const conn = await connect()
    const key = randomKey()
    await send(conn, ['XADD', key, '1-1', 'f', 'v'])
    await send(conn, ['XGROUP', 'CREATE', key, 'g', '0'])
    await send(conn, ['XREADGROUP', 'GROUP', 'g', 'c', 'STREAMS', key, '>'])

    const claim = ['XCLAIM', key, 'g', 'c', '0', '1-1']
    const deliveries = async () => {
      const reply = await replyOf(conn, ['XPENDING', key, 'g', '-', '+', '1'])
      return reply.split('\r\n').at(-2)
    }
    await send(conn, [...claim, 'RETRYCOUNT', PAST_SAFE, 'JUSTID'])
    assert.strictEqual(await deliveries(), `:${PAST_SAFE}`)
    await send(conn, claim)
    assert.strictEqual(await deliveries(), ':9007199254740994')
    await send(conn, ['XAUTOCLAIM', key, 'g', 'c', '0', '0'])
    assert.strictEqual(await deliveries(), ':9007199254740995')
    await send(conn, ['XREADGROUP', 'GROUP', 'g', 'c', 'STREAMS', key, '0'])
    assert.strictEqual(await deliveries(), ':9007199254740996')

    const full = await replyOf(conn, ['XINFO', 'STREAM', key, 'FULL'])
    assert.ok(full.includes(':9007199254740996\r\n'), full)

    // The counter wraps past LLONG_MAX.
    await send(conn, [...claim, 'RETRYCOUNT', MAX, 'JUSTID'])
    assert.strictEqual(await deliveries(), `:${MAX}`)
    await send(conn, claim)
    assert.strictEqual(await deliveries(), `:${MIN}`)
  })

  test('a DUMP keeps a delivery counter past 2^53', async () => {
    const conn = await connect()
    const key = randomKey()
    const copy = randomKey()
    await send(conn, ['XADD', key, '1-1', 'f', 'v'])
    await send(conn, ['XGROUP', 'CREATE', key, 'g', '0'])
    await send(conn, ['XREADGROUP', 'GROUP', 'g', 'c', 'STREAMS', key, '>'])
    await send(
      conn,
      ['XCLAIM', key, 'g', 'c', '0', '1-1'].concat(
        'RETRYCOUNT',
        PAST_SAFE,
        'JUSTID',
      ),
    )
    conn.write(commandFrame('DUMP', key))
    const dump = await conn.readRawFrame()
    const payload = dump.subarray(dump.indexOf('\r\n') + 2, dump.length - 2)
    await expectReply(conn, ['RESTORE', copy, '0', payload], OK)
    const reply = await replyOf(conn, ['XPENDING', copy, 'g', '-', '+', '1'])
    assert.strictEqual(reply.split('\r\n').at(-2), `:${PAST_SAFE}`)
  })

  test('HELLO refuses any int64 but 2 and 3 as a protocol version', async () => {
    const conn = await connect()
    const unsupported = '-NOPROTO unsupported protocol version\r\n'
    await expectReply(conn, ['HELLO', PAST_SAFE], unsupported)
    await expectReply(conn, ['HELLO', MIN], unsupported)
    await expectReply(
      conn,
      ['HELLO', PAST_MAX],
      '-ERR Protocol version is not an integer or out of range\r\n',
    )
  })

  test('key deadlines keep int64 precision', async t => {
    const conn = await connect()
    const key = randomKey()
    await send(conn, ['SET', key, 'v'])

    await expectReply(conn, ['EXPIRE', key, '99999999999999'], ':1\r\n')
    const left = 99999999999999000n - (await pttl(conn, key))
    assert.ok(left >= 0n && left < 5000n, `${left} ms since EXPIRE`)

    await expectReply(conn, ['PEXPIREAT', key, MAX], ':1\r\n')
    const before = BigInt(Date.now())
    const end = (await pttl(conn, key)) + before
    const drift = BigInt(MAX) - end
    assert.ok(drift > -5000n && drift < 5000n, `${drift} ms off the deadline`)

    if (legacy) {
      t.diagnostic('PEXPIRETIME is not in Redis 6.2')
      return
    }
    await expectReply(conn, ['PEXPIRETIME', key], `:${MAX}\r\n`)
    await expectReply(conn, ['EXPIRETIME', key], ':9223372036854776\r\n')

    // GT / LT tell neighbours apart, and every write path keeps the value.
    await expectReply(conn, ['SET', key, 'v', 'PXAT', PAST_SAFE], OK)
    await expectReply(conn, ['PEXPIRETIME', key], `:${PAST_SAFE}\r\n`)
    await expectReply(conn, ['PEXPIREAT', key, PAST_SAFE, 'GT'], ':0\r\n')
    await expectReply(conn, ['PEXPIREAT', key, PAST_SAFE, 'LT'], ':0\r\n')
    await expectReply(
      conn,
      ['PEXPIREAT', key, '9007199254740994', 'GT'],
      ':1\r\n',
    )
    await expectReply(conn, ['PEXPIREAT', key, PAST_SAFE, 'LT'], ':1\r\n')
    const renamed = randomKey()
    const copy = randomKey()
    await expectReply(conn, ['RENAME', key, renamed], OK)
    await expectReply(conn, ['PEXPIRETIME', renamed], `:${PAST_SAFE}\r\n`)
    await expectReply(conn, ['COPY', renamed, copy], ':1\r\n')
    await expectReply(conn, ['PEXPIRETIME', copy], `:${PAST_SAFE}\r\n`)
    await expectReply(
      conn,
      ['GETEX', copy, 'PXAT', '9007199254740995'],
      bulk('v'),
    )
    await expectReply(conn, ['PEXPIRETIME', copy], ':9007199254740995\r\n')

    conn.write(commandFrame('DUMP', copy))
    const dump = await conn.readRawFrame()
    const payload = dump.subarray(dump.indexOf('\r\n') + 2, dump.length - 2)
    await expectReply(conn, ['RESTORE', key, PAST_SAFE, payload, 'ABSTTL'], OK)
    await expectReply(conn, ['PEXPIRETIME', key], `:${PAST_SAFE}\r\n`)
  })

  async function pttl(conn: RawRedisConnection, key: string): Promise<bigint> {
    return BigInt((await replyOf(conn, ['PTTL', key])).slice(1, -2))
  }
})

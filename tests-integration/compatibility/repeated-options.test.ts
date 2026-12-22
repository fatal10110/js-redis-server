import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * Options given twice, and option words where a number belongs (#702, #718).
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 *
 * - SET and GETEX exclude only conflicting options: a repeat is accepted, the
 *   last value wins and is the only one validated.
 * - SINTERCARD and ZINTERCARD take the last LIMIT, but validate each one as
 *   they read it.
 * - ZRANGE and ZRANGESTORE refuse a repeated REV, BYSCORE or BYLEX. ZREVRANGE
 *   and Z[REV]RANGEBYLEX share that parser with the direction and range type
 *   already given, so there one is enough to fail.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'

const OK = '+OK\r\n'
const NIL = '$-1\r\n'
const QUEUED = '+QUEUED\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const NOT_FLOAT = '-ERR value is not a valid float\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const NO_LIMIT = "-ERR LIMIT can't be negative\r\n"
const LIMIT_WITHOUT_BY =
  '-ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX\r\n'
const WITHSCORES_BYLEX =
  '-ERR syntax error, WITHSCORES not supported in combination with BYLEX\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const badExpire = (command: string) =>
  legacy
    ? `-ERR invalid expire time in ${command}\r\n`
    : `-ERR invalid expire time in '${command}' command\r\n`

const bulk = (value: string) => `$${Buffer.byteLength(value)}\r\n${value}\r\n`
const list = (...values: string[]) =>
  `*${values.length}\r\n${values.map(bulk).join('')}`

describe(`repeated options (${testRunner.getBackendName()}, ${profile})`, () => {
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

  /** The TTL in seconds is within (min, max]. */
  async function expectTtl(
    conn: RawRedisConnection,
    key: string,
    min: number,
    max: number,
  ): Promise<void> {
    conn.write(commandFrame('TTL', key))
    const reply = (await conn.readRawFrame()).toString()
    const ttl = Number(reply.slice(1).trim())
    assert.ok(ttl > min && ttl <= max, `TTL ${reply} not in (${min}, ${max}]`)
  }

  test('SET takes the last of a repeated expire option', async () => {
    const conn = await connect()
    const key = randomKey()
    const now = Math.floor(Date.now() / 1000)

    await expectReply(conn, ['SET', key, 'v', 'EX', '100', 'ex', '200'], OK)
    await expectTtl(conn, key, 100, 200)
    await expectReply(
      conn,
      ['SET', key, 'v', 'PX', '500000', 'PX', '300000'],
      OK,
    )
    await expectTtl(conn, key, 200, 300)
    await expectReply(
      conn,
      ['SET', key, 'v', 'EXAT', '1', 'EXAT', String(now + 1000)],
      OK,
    )
    await expectTtl(conn, key, 900, 1001)
    await expectReply(
      conn,
      ['SET', key, 'v', 'PXAT', '1', 'PXAT', String((now + 2000) * 1000)],
      OK,
    )
    await expectTtl(conn, key, 1900, 2001)
  })

  test('SET validates only the last expire value', async () => {
    const conn = await connect()
    const key = randomKey()

    for (const ignored of ['abc', '0', '-1']) {
      await expectReply(conn, ['SET', key, 'v', 'EX', ignored, 'EX', '100'], OK)
    }
    await expectReply(
      conn,
      ['SET', key, 'v', 'EX', '100', 'EX', '0'],
      badExpire('set'),
    )
    await expectReply(
      conn,
      ['SET', key, 'v', 'EX', '100', 'EX', 'abc'],
      NOT_INTEGER,
    )
  })

  test('SET accepts repeated NX, XX, GET and KEEPTTL', async () => {
    const conn = await connect()
    const key = randomKey()
    const set = randomKey()
    await send(conn, ['SADD', set, 'a'])

    await expectReply(conn, ['SET', key, 'v', 'XX', 'XX'], NIL)
    await expectReply(conn, ['SET', key, 'v', 'NX', 'NX'], OK)
    await expectReply(conn, ['SET', key, 'w', 'NX', 'nx'], NIL)
    await expectReply(conn, ['SET', key, 'w', 'XX', 'XX', 'EX', '100'], OK)
    await expectReply(conn, ['SET', key, 'x', 'KEEPTTL', 'KEEPTTL'], OK)
    await expectTtl(conn, key, 0, 100)
    await expectReply(conn, ['SET', key, 'y', 'GET', 'GET'], bulk('x'))
    await expectReply(conn, ['GET', key], bulk('y'))
    await expectReply(conn, ['SET', set, 'v', 'GET', 'GET'], WRONGTYPE)
  })

  test('SET still refuses options that conflict', async () => {
    const conn = await connect()
    const key = randomKey()
    for (const options of [
      ['NX', 'XX'],
      ['XX', 'XX', 'NX'],
      ['EX', '10', 'PX', '20000'],
      ['EX', '10', 'EXAT', '20000'],
      ['EX', '10', 'EX', '10', 'PX', '10'],
      ['EX', '10', 'KEEPTTL'],
      ['KEEPTTL', 'KEEPTTL', 'EX', '10'],
      ['EX', '10', 'EX'],
    ]) {
      await expectReply(conn, ['SET', key, 'v', ...options], SYNTAX)
    }
    await expectReply(conn, ['EXISTS', key], ':0\r\n')
  })

  test('GETEX takes the last of a repeated option', async () => {
    const conn = await connect()
    const key = randomKey()
    const set = randomKey()
    const now = Math.floor(Date.now() / 1000)
    await send(conn, ['SET', key, 'v'])
    await send(conn, ['SADD', set, 'a'])

    const value = bulk('v')
    await expectReply(conn, ['GETEX', key, 'EX', '100', 'EX', '200'], value)
    await expectTtl(conn, key, 100, 200)
    await expectReply(
      conn,
      ['GETEX', key, 'PX', '500000', 'px', '300000'],
      value,
    )
    await expectTtl(conn, key, 200, 300)
    await expectReply(
      conn,
      ['GETEX', key, 'EXAT', '1', 'EXAT', String(now + 1000)],
      value,
    )
    await expectTtl(conn, key, 900, 1001)
    await expectReply(
      conn,
      ['GETEX', key, 'PXAT', '1', 'PXAT', String((now + 2000) * 1000)],
      value,
    )
    await expectTtl(conn, key, 1900, 2001)
    await expectReply(conn, ['GETEX', key, 'PERSIST', 'PERSIST'], value)
    await expectReply(conn, ['TTL', key], ':-1\r\n')

    await expectReply(conn, ['GETEX', key, 'EX', 'abc', 'EX', '10'], value)
    await expectReply(conn, ['GETEX', key, 'EX', '0', 'EX', '10'], value)
    await expectReply(
      conn,
      ['GETEX', key, 'EX', '10', 'EX', '0'],
      badExpire('getex'),
    )
    await expectReply(conn, ['GETEX', randomKey(), 'EX', '10', 'EX', '20'], NIL)
    await expectReply(conn, ['GETEX', set, 'EX', '1', 'EX', '2'], WRONGTYPE)

    for (const options of [
      ['EX', '10', 'PERSIST'],
      ['PERSIST', 'PERSIST', 'EX', '10'],
      ['EX', '10', 'PX', '100'],
      ['EX', '10', 'EX'],
    ]) {
      await expectReply(conn, ['GETEX', key, ...options], SYNTAX)
    }
  })

  for (const command of ['SINTERCARD', 'ZINTERCARD']) {
    test(`${command} takes the last LIMIT and validates each`, async t => {
      if (legacy) {
        t.skip('not in Redis 6.2')
        return
      }
      const conn = await connect()
      const set = randomKey()
      const text = randomKey()
      await send(
        conn,
        command === 'SINTERCARD'
          ? ['SADD', set, 'a', 'b', 'c']
          : ['ZADD', set, '1', 'a', '2', 'b', '3', 'c'],
      )
      await send(conn, ['SET', text, 'v'])

      const card = (key: string, ...limits: string[]) => [
        command,
        '1',
        key,
        ...limits.flatMap(limit => ['LIMIT', limit]),
      ]
      await expectReply(conn, card(set, '2', '1'), ':1\r\n')
      await expectReply(conn, card(set, '1', '2'), ':2\r\n')
      await expectReply(conn, card(set, '1', '2', '0'), ':3\r\n')
      await expectReply(conn, card(set, '1', '-1'), NO_LIMIT)
      await expectReply(conn, card(set, '-1', '1'), NO_LIMIT)
      await expectReply(conn, card(set, 'abc', '1'), NO_LIMIT)
      await expectReply(conn, card(text, '1', '2'), WRONGTYPE)
      await expectReply(conn, [...card(set, '1'), 'LIMIT'], SYNTAX)
      await expectReply(conn, [...card(set, '1'), 'NOPE', '1'], SYNTAX)
      await expectReply(conn, [...card(set, '-1'), 'NOPE'], NO_LIMIT)
    })
  }

  test('SRANDMEMBER refuses extra arguments before anything else', async () => {
    const conn = await connect()
    const set = randomKey()
    const text = randomKey()
    await send(conn, ['SADD', set, 'a'])
    await send(conn, ['SET', text, 'v'])

    for (const args of [
      [set, '1', '2'],
      [set, 'x', '2'],
      [set, '-1', '2', '3'],
      [randomKey(), '1', '2'],
      [text, '1', '2'],
    ]) {
      await expectReply(conn, ['SRANDMEMBER', ...args], SYNTAX)
    }
    await expectReply(conn, ['SRANDMEMBER', set], bulk('a'))
    await expectReply(conn, ['SRANDMEMBER', set, '1'], list('a'))
    await expectReply(
      conn,
      ['SRANDMEMBER'],
      "-ERR wrong number of arguments for 'srandmember' command\r\n",
    )
  })

  test('ZRANGE and ZRANGESTORE refuse a repeated REV, BYSCORE or BYLEX', async () => {
    const conn = await connect()
    const zset = randomKey()
    const tag = `{${zset}}`
    await send(conn, ['ZADD', zset, '1', 'a', '2', 'b'])

    for (const range of [
      ['0', '-1', 'REV', 'REV'],
      ['0', '9', 'BYSCORE', 'BYSCORE'],
      ['-', '+', 'BYLEX', 'BYLEX'],
      ['9', '0', 'BYSCORE', 'REV', 'rev'],
      ['0', '9', 'BYSCORE', 'BYLEX'],
      ['-', '+', 'BYLEX', 'BYSCORE'],
    ]) {
      await expectReply(conn, ['ZRANGE', zset, ...range], SYNTAX)
      await expectReply(conn, ['ZRANGESTORE', tag, zset, ...range], SYNTAX)
    }
    await expectReply(conn, ['EXISTS', tag], ':0\r\n')

    await expectReply(
      conn,
      ['ZRANGE', zset, '0', '-1', 'WITHSCORES', 'WITHSCORES'],
      list('a', '1', 'b', '2'),
    )
    await expectReply(
      conn,
      ['ZRANGE', zset, '0', '9', 'BYSCORE'].concat(
        ['LIMIT', '0', '1'],
        ['LIMIT', '1', '1'],
      ),
      list('b'),
    )
    await expectReply(
      conn,
      ['ZRANGE', zset, '9', '0', 'REV', 'BYSCORE'],
      list('b', 'a'),
    )
  })

  test('ZREVRANGE parses its options as ZRANGE does, REV already given', async () => {
    const conn = await connect()
    const zset = randomKey()
    const text = randomKey()
    await send(conn, ['ZADD', zset, '1', 'a', '2', 'b', '3', 'c'])
    await send(conn, ['SET', text, 'v'])

    const cases: [string[], string][] = [
      [['0', '-1'], list('c', 'b', 'a')],
      [['-2', '9'], list('b', 'a')],
      [['2', '1'], '*0\r\n'],
      [['0', '0', 'WITHSCORES'], list('c', '3')],
      [['0', '1', 'WITHSCORES', 'withscores'], list('c', '3', 'b', '2')],
      [['0', '-1', 'REV'], SYNTAX],
      [['0', '-1', 'BYSCORE'], SYNTAX],
      [['0', '-1', 'BYLEX'], SYNTAX],
      [['0', '-1', 'FOO'], SYNTAX],
      [['0', '-1', 'LIMIT', '0'], SYNTAX],
      [['0', '-1', 'LIMIT', '0', '1'], LIMIT_WITHOUT_BY],
      [['0', '-1', 'LIMIT', 'a', '1'], NOT_INTEGER],
      [['x', '-1'], NOT_INTEGER],
      [['x', '-1', 'FOO'], SYNTAX],
    ]
    for (const [args, reply] of cases) {
      await expectReply(conn, ['ZREVRANGE', zset, ...args], reply)
    }
    await expectReply(conn, ['ZREVRANGE', randomKey(), '0', '-1'], '*0\r\n')
    await expectReply(conn, ['ZREVRANGE', text, '0', '-1'], WRONGTYPE)
    await expectReply(conn, ['ZREVRANGE', text, '0', '-1', 'FOO'], SYNTAX)
    await expectReply(
      conn,
      ['ZREVRANGE', zset, '0'],
      "-ERR wrong number of arguments for 'zrevrange' command\r\n",
    )
  })

  test('ZRANGEBYLEX and ZREVRANGEBYLEX take the last LIMIT', async () => {
    const conn = await connect()
    const zset = randomKey()
    await send(conn, ['ZADD', zset, '0', 'a', '0', 'b', '0', 'c'])

    for (const range of [
      ['ZRANGEBYLEX', zset, '-', '+'],
      ['ZREVRANGEBYLEX', zset, '+', '-'],
    ]) {
      const first = ['LIMIT', '0', '1']
      await expectReply(
        conn,
        [...range, ...first, 'LIMIT', '1', '1'],
        list('b'),
      )
      await expectReply(
        conn,
        [...range, ...first, 'LIMIT', 'a', '1'],
        NOT_INTEGER,
      )
      await expectReply(conn, [...range, ...first, 'LIMIT', '1'], SYNTAX)
      await expectReply(conn, [...range, 'WITHSCORES'], WITHSCORES_BYLEX)
      await expectReply(
        conn,
        [...range, 'WITHSCORES', ...first],
        WITHSCORES_BYLEX,
      )
      await expectReply(conn, [...range, 'WITHSCORES', 'FOO'], SYNTAX)
      await expectReply(conn, [...range, 'REV'], SYNTAX)
      await expectReply(conn, [...range, 'BYLEX'], SYNTAX)
    }
    await expectReply(
      conn,
      ['ZRANGEBYLEX', zset, 'x', '+', 'WITHSCORES'],
      WITHSCORES_BYLEX,
    )
  })

  test('ZINCRBY reads a leading ZADD option word as an option', async () => {
    const conn = await connect()
    const zset = randomKey()
    const text = randomKey()
    await send(conn, ['ZADD', zset, '1', 'a'])
    await send(conn, ['SET', text, 'v'])

    for (const word of ['NX', 'XX', 'CH', 'INCR', 'GT', 'LT', 'xx', 'Lt']) {
      for (const key of [zset, text, randomKey()]) {
        await expectReply(conn, ['ZINCRBY', key, word, 'a'], SYNTAX)
      }
    }
    await expectReply(conn, ['ZINCRBY', zset, 'NX', 'XX'], SYNTAX)
    await expectReply(conn, ['ZINCRBY', zset, 'foo', 'a'], NOT_FLOAT)
    await expectReply(conn, ['ZINCRBY', zset, 'NXX', 'a'], NOT_FLOAT)
    await expectReply(conn, ['ZINCRBY', zset, '2', 'XX'], bulk('2'))
    await expectReply(conn, ['ZSCORE', zset, 'a'], bulk('1'))
  })

  test('MULTI queues each of them, EXEC and scripts answer the same', async () => {
    const conn = await connect()
    const text = randomKey()
    const set = randomKey()
    const zset = randomKey()
    await send(conn, ['SADD', set, 'a'])
    await send(conn, ['ZADD', zset, '1', 'a'])

    const cases: [string[], string][] = [
      [['SET', text, 'v', 'EX', '10', 'EX', '20'], OK],
      [['GETEX', text, 'PERSIST', 'PERSIST'], bulk('v')],
      [['ZINCRBY', zset, 'XX', 'a'], SYNTAX],
      [['SRANDMEMBER', set, '1', '2'], SYNTAX],
      [['ZRANGE', zset, '0', '1', 'REV', 'REV'], SYNTAX],
      [['ZREVRANGE', zset, '0', '1', 'REV'], SYNTAX],
      [['ZREVRANGE', zset, 'x', '1'], NOT_INTEGER],
      [['ZRANGEBYLEX', zset, '-', '+', 'WITHSCORES'], WITHSCORES_BYLEX],
    ]

    await expectReply(conn, ['MULTI'], OK)
    for (const [args] of cases) await expectReply(conn, args, QUEUED)
    await expectReply(
      conn,
      ['EXEC'],
      `*${cases.length}\r\n${cases.map(([, reply]) => reply).join('')}`,
    )

    for (const [[name, key, ...rest], reply] of cases) {
      await expectReply(
        conn,
        [
          'EVAL',
          'return redis.pcall(ARGV[1], KEYS[1], unpack(ARGV, 2))',
          '1',
          key,
          name,
          ...rest,
        ],
        reply,
      )
    }
  })
})

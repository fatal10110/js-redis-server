import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * Which cursors the SCAN family takes for a number (#869).
 *
 * Redis before 7.4 reads the cursor with strtoul() and refuses only leading
 * whitespace (redis@7.2.4 db.c:885), so an empty or negative cursor scans.
 * From Redis 7.4 / Valkey 8.0 string2ull() (redis@7.4.4 util.c:510) refuses
 * those, but takes leading whitespace. Checked against redis-server 6.2.14,
 * 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 *
 * The keys are small enough to come back whole whatever the cursor: which
 * elements a hashtable returns for these depends on the server's hash seed.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const lenient = ['redis-6.2', 'redis-7.0', 'redis-7.2'].includes(profile)

const INVALID = '-ERR invalid cursor\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const EMPTY_SCAN = '*2\r\n$1\r\n0\r\n*0\r\n'
const PAIR = '*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n'

describe(`SCAN cursors (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  async function hash(): Promise<string> {
    const key = randomKey()
    await send(conn, ['HSET', key, 'a', '1'])
    return key
  }

  test('an empty or negative cursor scans before 7.4', async () => {
    const key = await hash()
    const cursors = ['', '-1', '-9223372036854775808']
    for (const cursor of cursors) {
      await expectReply(conn, ['HSCAN', key, cursor], lenient ? PAIR : INVALID)
    }

    const set = randomKey()
    const zset = randomKey()
    await send(conn, ['SADD', set, '7'])
    await send(conn, ['ZADD', zset, '1', 'a'])
    for (const cursor of ['', '-1']) {
      await expectReply(
        conn,
        ['SSCAN', set, cursor],
        lenient ? '*2\r\n$1\r\n0\r\n*1\r\n$1\r\n7\r\n' : INVALID,
      )
      await expectReply(conn, ['ZSCAN', zset, cursor], lenient ? PAIR : INVALID)
      await expectReply(
        conn,
        ['SSCAN', randomKey(), cursor],
        lenient ? EMPTY_SCAN : INVALID,
      )
    }
    await expectReply(
      conn,
      ['SCAN', '-1', 'COUNT', '1000', 'MATCH', randomKey()],
      lenient ? EMPTY_SCAN : INVALID,
    )
  })

  test('an accepted cursor leaves the later errors', async () => {
    const key = await hash()
    for (const cursor of ['', '-1']) {
      const rows: [string[], string][] = [
        [['SCAN', cursor, 'COUNT', 'abc'], NOT_INTEGER],
        [['SCAN', cursor, 'COUNT', '0'], SYNTAX],
        [['SCAN', cursor, 'BAD'], SYNTAX],
        [['HSCAN', key, cursor, 'BAD'], SYNTAX],
        [['ZSCAN', key, cursor], WRONGTYPE],
      ]
      for (const [args, reply] of rows) {
        await expectReply(conn, args, lenient ? reply : INVALID)
      }
    }
  })

  test('in a transaction and from a script', async () => {
    const key = await hash()
    const reply = lenient ? PAIR : INVALID
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, ['HSCAN', key, '-1'], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*1\r\n${reply}`)
    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('HSCAN', KEYS[1], '-1')", '1', key],
      reply,
    )
  })

  test('leading whitespace is taken from 7.4', async () => {
    const key = await hash()
    for (const cursor of [' 1', '\t1', '\n1', '\v1', '\f1', '\r1', ' +5']) {
      await expectReply(conn, ['HSCAN', key, cursor], lenient ? INVALID : PAIR)
    }
    await expectReply(conn, ['HSCAN', key, ' -1'], lenient ? INVALID : PAIR)
  })

  test('a NUL byte after a negative cursor', async () => {
    // valkey@9.0.0 db.c:1100 passes the length with the NUL, so the sign goes
    // unseen; the others see a C string (#883).
    const taken = lenient || profile === 'valkey-9.0'
    const key = await hash()
    for (const cursor of ['-1\0', '-1\0x', '-9223372036854775808\0']) {
      await expectReply(conn, ['HSCAN', key, cursor], taken ? PAIR : INVALID)
      for (const command of ['SSCAN', 'ZSCAN']) {
        await expectReply(
          conn,
          [command, randomKey(), cursor],
          taken ? EMPTY_SCAN : INVALID,
        )
      }
      await expectReply(
        conn,
        ['SCAN', cursor, 'COUNT', '1000', 'MATCH', randomKey()],
        taken ? EMPTY_SCAN : INVALID,
      )
      await expectReply(
        conn,
        [
          'EVAL',
          "return redis.pcall('HSCAN', KEYS[1], ARGV[1])",
          '1',
          key,
          cursor,
        ],
        taken ? PAIR : INVALID,
      )
    }
    for (const cursor of ['5\0zz', '-9223372036854775809\0']) {
      await expectReply(conn, ['HSCAN', key, cursor], PAIR)
    }
    await expectReply(conn, ['HSCAN', key, ' -1\0'], lenient ? INVALID : PAIR)
  })

  test('cursors every version reads alike', async () => {
    const key = await hash()
    const accepted = [
      ...['0', '007', '+1', '+0', '-0', '-05'],
      ...['18446744073709551615', '-9223372036854775809'],
      ...['-18446744073709551615', '1\0x'],
    ]
    for (const cursor of accepted) {
      await expectReply(conn, ['HSCAN', key, cursor], PAIR)
    }
    const refused = [
      ...['abc', '-abc', '+', '-', '+-1', '1x', '1 ', ' ', '0x10'],
      ...['18446744073709551616', '-18446744073709551616'],
    ]
    for (const cursor of refused) {
      await expectReply(conn, ['HSCAN', key, cursor], INVALID)
    }
    // A cursor is a C string: this one is empty.
    await expectReply(conn, ['HSCAN', key, '\0x'], lenient ? PAIR : INVALID)
  })
})

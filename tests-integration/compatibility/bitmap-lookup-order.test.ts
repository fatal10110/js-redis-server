import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * Whether BITCOUNT and BITPOS read their range before or after the key lookup
 * (#658). Redis up to 7.2 looks the key up first, so a missing or wrong-type
 * key answers whatever the range says (redis@7.2.4 bitops.c:805-817, 898-903);
 * Redis 7.4 and Valkey 8.0 report a bad range first (redis@7.4.0
 * bitops.c:785-800, valkey@8.0.0 bitops.c:798-816, 903-921). Checked against
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'
const lookupFirst = legacy || profile === 'redis-7.0' || profile === 'redis-7.2'
const startOnly = profile === 'valkey-8.0' || profile === 'valkey-9.0'

const SYNTAX = '-ERR syntax error\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const NOT_A_BIT = '-ERR The bit argument must be 1 or 0.\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'

describe(`BITCOUNT / BITPOS lookup order (${profile}, ${testRunner.getBackendName()})`, () => {
  let conn: RawRedisConnection
  const run = randomKey()
  const missing = `bitorder:${run}:missing`
  const list = `bitorder:${run}:list`
  const s = `bitorder:${run}:s`

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    await expectReply(conn, ['SET', s, 'abc'], '+OK\r\n')
    await expectReply(conn, ['LPUSH', list, 'a'], ':1\r\n')
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  // The bad-range error from 7.4 / valkey 8.0; before, the key's own answer.
  const badCountRanges: [range: string[], error: string][] = [
    [['a', 'b'], NOT_INTEGER],
    [['0', '1', '2'], SYNTAX],
    [['0', '1', 'BIT', 'x'], SYNTAX],
    ...(startOnly ? [] : ([[['0'], SYNTAX]] as [string[], string][])),
  ]
  const badPosRanges: [range: string[], error: string][] = [
    [['a'], NOT_INTEGER],
    [['0', 'a'], NOT_INTEGER],
    [['0', '1', 'x'], SYNTAX],
    [['0', '1', '2', '3'], SYNTAX],
  ]

  test('a missing key', async () => {
    for (const [range, error] of badCountRanges) {
      await expectReply(
        conn,
        ['BITCOUNT', missing, ...range],
        lookupFirst ? ':0\r\n' : error,
      )
    }
    for (const [range, error] of badPosRanges) {
      await expectReply(
        conn,
        ['BITPOS', missing, '1', ...range],
        lookupFirst ? ':-1\r\n' : error,
      )
      await expectReply(
        conn,
        ['BITPOS', missing, '0', ...range],
        lookupFirst ? ':0\r\n' : error,
      )
    }
  })

  test('a key of the wrong type', async () => {
    for (const [range, error] of badCountRanges) {
      await expectReply(
        conn,
        ['BITCOUNT', list, ...range],
        lookupFirst ? WRONGTYPE : error,
      )
    }
    for (const [range, error] of badPosRanges) {
      await expectReply(
        conn,
        ['BITPOS', list, '1', ...range],
        lookupFirst ? WRONGTYPE : error,
      )
    }
  })

  test('a string reports the bad range, and the bit is read before any lookup', async () => {
    for (const [range, error] of badCountRanges) {
      await expectReply(conn, ['BITCOUNT', s, ...range], error)
    }
    for (const [range, error] of badPosRanges) {
      await expectReply(conn, ['BITPOS', s, '1', ...range], error)
    }
    await expectReply(conn, ['BITPOS', missing, '2', 'a'], NOT_A_BIT)
    await expectReply(conn, ['BITPOS', list, '2'], NOT_A_BIT)
  })

  test('inside MULTI and from a script', async () => {
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, ['BITCOUNT', missing, 'a', 'b'], '+QUEUED\r\n')
    await expectReply(conn, ['BITPOS', list, '1', 'a'], '+QUEUED\r\n')
    await expectReply(
      conn,
      ['EXEC'],
      lookupFirst
        ? `*2\r\n:0\r\n${WRONGTYPE}`
        : `*2\r\n${NOT_INTEGER}${NOT_INTEGER}`,
    )
    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('BITPOS', KEYS[1], 1, 'a')", '1', missing],
      lookupFirst ? ':-1\r\n' : NOT_INTEGER,
    )
  })

  test('BITCOUNT start > end, both negative, with a bad unit', async () => {
    // Redis 7.0 and 7.2 answer 0 for the range before they read the unit
    // (redis@7.2.4 bitops.c:819-831).
    await expectReply(
      conn,
      ['BITCOUNT', s, '-1', '-2', 'FOO'],
      lookupFirst && !legacy ? ':0\r\n' : SYNTAX,
    )
  })
})

import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * HSETEX with a negative numfields whose double wraps to the number of
 * arguments (#909). Valkey 9.0 compares `num_fields * 2` as an int64 and has no
 * lower bound (valkey@9.0.0 t_hash.c:1203), so it takes the count, writes every
 * field, and replies 0 because it did not write that many. Checked against
 * redis-server 8.0.0 and valkey-server 9.0.0.
 */
const testRunner = new TestRunner()
const valkey = activeProfile === 'valkey-9.0'
const skip =
  valkey || activeProfile === 'redis-8.0' ? false : 'the profile has no HSETEX'

/** Twice these is 0, 2 and 4 modulo 2^64. */
const NONE = '-9223372036854775808'
const ONE = '-9223372036854775807'
const TWO = '-9223372036854775806'

const ZERO = ':0\r\n'
const BAD_COUNT = '-ERR invalid number of fields\r\n'
const NUMFIELDS =
  '-ERR numfields should be greater than 0 and match the provided number of fields\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const ARITY = "-ERR wrong number of arguments for 'hsetex' command\r\n"

const bulks = (...values: string[]) =>
  `*${values.length}\r\n${values.map(value => `$${value.length}\r\n${value}\r\n`).join('')}`

describe(
  `HSETEX negative numfields (${testRunner.getBackendName()}, ${activeProfile})`,
  { skip },
  () => {
    let conn: RawRedisConnection

    before(async () => {
      const port = await testRunner.setupRawStandalone()
      conn = await RawRedisConnection.connect('127.0.0.1', port)
    })

    after(async () => {
      conn?.close()
      await testRunner.cleanup()
    })

    /** Valkey's reply to an HSETEX that Redis refuses for its count. */
    const expectHsetex = (args: string[], reply: string) =>
      expectReply(conn, ['HSETEX', ...args], valkey ? reply : BAD_COUNT)
    const expectHash = (key: string, ...fields: string[]) =>
      expectReply(conn, ['HGETALL', key], bulks(...(valkey ? fields : [])))

    test('sets the fields and replies 0', async () => {
      const key = randomKey()
      await expectHsetex([key, 'FIELDS', ONE, 'f', 'v'], ZERO)
      await expectHash(key, 'f', 'v')

      const other = randomKey()
      await expectHsetex([other, 'FIELDS', TWO, 'f', 'w', 'g', 'x'], ZERO)
      await expectHash(other, 'f', 'w', 'g', 'x')
    })

    test('any other count is refused', async () => {
      const key = randomKey()
      for (const count of ['-1', '-2', NONE, TWO]) {
        await expectHsetex([key, 'FIELDS', count, 'f', 'w'], NUMFIELDS)
      }
      await expectReply(conn, ['EXISTS', key], ZERO)
    })

    test('FNX and FXX', async () => {
      const key = randomKey()
      await expectHsetex([key, 'FXX', 'FIELDS', ONE, 'f', '1'], ZERO)
      await expectReply(conn, ['EXISTS', key], ZERO)
      await expectHsetex([key, 'FNX', 'FIELDS', ONE, 'f', '1'], ZERO)
      await expectHash(key, 'f', '1')
      await expectHsetex([key, 'FNX', 'FIELDS', ONE, 'f', '2'], ZERO)
      await expectHash(key, 'f', '1')
      await expectHsetex([key, 'FXX', 'FIELDS', ONE, 'f', '3'], ZERO)
      await expectHash(key, 'f', '3')
    })

    test('an expire time', async () => {
      const key = randomKey()
      await expectHsetex([key, 'EX', '1000', 'FIELDS', ONE, 'f', '1'], ZERO)
      if (valkey) {
        await expectReply(
          conn,
          ['HTTL', key, 'FIELDS', '1', 'f'],
          '*1\r\n:1000\r\n',
        )
      }

      // A past one deletes the fields given.
      const past = randomKey()
      await send(conn, ['HSET', past, 'f', '1', 'g', '2', 'h', '3'])
      await expectHsetex([past, 'EXAT', '1', 'FIELDS', ONE, 'f', 'v'], ZERO)
      await expectHsetex(
        [past, 'EXAT', '1', 'FIELDS', TWO, 'g', 'v', 'no', 'v'],
        ZERO,
      )
      await expectReply(conn, ['HLEN', past], valkey ? ':1\r\n' : ':3\r\n')
      await expectHsetex([past, 'EXAT', '1', 'FIELDS', ONE, 'h', 'v'], ZERO)
      await expectReply(conn, ['EXISTS', past], valkey ? ZERO : ':1\r\n')
    })

    test('no field at all', async () => {
      // With an option, so that Valkey's arity lets it through.
      const args = (...options: string[]) => [...options, 'FIELDS', NONE]
      const refused = valkey ? ZERO : ARITY
      const key = randomKey()
      await expectReply(conn, ['HSETEX', key, 'FIELDS', NONE], ARITY)

      const missing = randomKey()
      await expectReply(
        conn,
        ['HSETEX', missing, ...args('KEEPTTL', 'FXX')],
        refused,
      )
      await expectReply(conn, ['EXISTS', missing], ZERO)

      // A missing key is left as an empty hash.
      for (const options of [
        ['EX', '100'],
        ['EXAT', '1'],
        ['KEEPTTL', 'FNX'],
      ]) {
        const created = randomKey()
        await expectReply(
          conn,
          ['HSETEX', created, ...args(...options)],
          refused,
        )
        await expectReply(conn, ['EXISTS', created], valkey ? ':1\r\n' : ZERO)
        await expectReply(conn, ['HLEN', created], ZERO)
      }

      await send(conn, ['HSET', key, 'f', '1'])
      await expectReply(conn, ['HSETEX', key, ...args('EXAT', '1')], refused)
      await expectReply(conn, ['HGETALL', key], bulks('f', '1'))
      if (valkey) {
        await expectHsetex([key, ...args('EX', 'abc')], NOT_INTEGER)
      }
    })

    test('a key of another type', async () => {
      const key = randomKey()
      await send(conn, ['SET', key, 'v'])
      // Redis reads the count before it looks the key up too.
      await expectReply(
        conn,
        ['HSETEX', key, 'FIELDS', ONE, 'f', 'v'],
        valkey ? WRONGTYPE : BAD_COUNT,
      )
    })

    test('in a transaction and from a script', async () => {
      const reply = valkey ? ZERO : BAD_COUNT
      const key = randomKey()
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(
        conn,
        ['HSETEX', key, 'FIELDS', ONE, 'f', '1'],
        '+QUEUED\r\n',
      )
      await expectReply(conn, ['EXEC'], `*1\r\n${reply}`)
      await expectHash(key, 'f', '1')
      await expectReply(
        conn,
        [
          'EVAL',
          "return redis.pcall('HSETEX', KEYS[1], 'FIELDS', ARGV[1], 'f', '2')",
          '1',
          key,
          ONE,
        ],
        reply,
      )
      await expectHash(key, 'f', '2')
    })
  },
)

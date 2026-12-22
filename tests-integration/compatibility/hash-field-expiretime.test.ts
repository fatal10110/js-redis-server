import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, expectReplyPrefix } from '../raw-tcp/helpers'

/**
 * Hash field expire times by profile: HEXPIRETIME / HPEXPIRETIME and the
 * HSETEX option errors (#651), and the largest expire time a field takes
 * (#665). Redis 7.4+ caps it at 2^46 - 1 ms; Valkey 9.0 takes any int64
 * (valkey@9.0.0 expire.c:717). Checked against redis-server 6.2.14, 7.4.4,
 * 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const valkey = profile === 'valkey-9.0'
const redis80 = profile === 'redis-8.0'
const supported = valkey || redis80 || profile === 'redis-7.4'

const MAX = '9223372036854775807'
const MAX_SECONDS = '9223372036854775'
const REDIS_MAX = '70368744177663'

const SYNTAX = '-ERR syntax error\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const NOT_POSITIVE = '-ERR Number of fields must be a positive integer\r\n'
const NUMFIELDS =
  '-ERR numfields should be greater than 0 and match the provided number of fields\r\n'
const EXPIRE_OPTION_CONFLICT =
  '-ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified\r\n'
const CONDITION_CONFLICT =
  '-ERR Only one of FXX or FNX arguments can be specified\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'

const ints = (...values: (number | string)[]) =>
  `*${values.length}\r\n${values.map(value => `:${value}\r\n`).join('')}`
const invalidExpire = (command: string) =>
  `-ERR invalid expire time in '${command}' command\r\n`

describe(`hash field expire times (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  let str: string

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    str = `hfe:${randomKey()}:string`
    await expectReply(conn, ['SET', str, 'x'], '+OK\r\n')
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function newHash(...fields: string[]): Promise<string> {
    const key = `hfe:${randomKey()}`
    const pairs = fields.flatMap(field => [field, '1'])
    await expectReply(conn, ['HSET', key, ...pairs], `:${fields.length}\r\n`)
    return key
  }

  async function integerReply(...args: string[]): Promise<bigint> {
    conn.write(commandFrame(...args))
    const reply = (await conn.readRawFrame()).toString()
    const match = /^\*1\r\n:(-?\d+)\r\n$/.exec(reply)
    assert.ok(match, `${args.join(' ')}: ${JSON.stringify(reply)}`)
    return BigInt(match[1])
  }

  test(
    'HEXPIRETIME / HPEXPIRETIME are unknown before redis 7.4 / valkey 9.0',
    { skip: supported },
    async () => {
      for (const command of ['HEXPIRETIME', 'HPEXPIRETIME']) {
        await expectReplyPrefix(
          conn,
          [command, str, 'FIELDS', '1', 'a'],
          '-ERR unknown command',
        )
      }
    },
  )

  describe('HEXPIRETIME / HPEXPIRETIME', { skip: !supported }, () => {
    test('answer the time, -1 without a TTL and -2 for a missing field', async () => {
      const key = await newHash('a', 'b')
      const fields = ['FIELDS', '3', 'a', 'b', 'nofield']
      await expectReply(conn, ['HEXPIRETIME', key, ...fields], ints(-1, -1, -2))
      await expectReply(
        conn,
        ['HEXPIREAT', key, '9999999999', 'FIELDS', '1', 'a'],
        ints(1),
      )
      await expectReply(
        conn,
        ['HEXPIRETIME', key, ...fields],
        ints(9999999999, -1, -2),
      )
      await expectReply(
        conn,
        ['HPEXPIRETIME', key, ...fields],
        ints(9999999999000, -1, -2),
      )
      await expectReply(
        conn,
        ['HPEXPIRETIME', `${key}:missing`, 'fields', '2', 'a', 'b'],
        ints(-2, -2),
      )
    })

    test('work inside MULTI and from a script', async () => {
      const key = await newHash('a')
      const args = [key, 'FIELDS', '1', 'a']
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, ['HEXPIRETIME', ...args], '+QUEUED\r\n')
      await expectReply(conn, ['EXEC'], `*1\r\n${ints(-1)}`)
      await expectReply(
        conn,
        [
          'EVAL',
          "return redis.pcall('HPEXPIRETIME', KEYS[1], 'FIELDS', 1, 'a')",
          '1',
          key,
        ],
        ints(-1),
      )
    })

    test('seconds round up on redis, to the nearest on valkey', async () => {
      const key = await newHash('a')
      const rows: [string, number][] = [
        ['9999999999001', valkey ? 9999999999 : 10000000000],
        ['9999999999499', valkey ? 9999999999 : 10000000000],
        ['9999999999500', 10000000000],
        ['9999999999000', 9999999999],
      ]
      for (const [ms, seconds] of rows) {
        await expectReply(
          conn,
          ['HPEXPIREAT', key, ms, 'FIELDS', '1', 'a'],
          ints(1),
        )
        await expectReply(
          conn,
          ['HEXPIRETIME', key, 'FIELDS', '1', 'a'],
          ints(seconds),
        )
      }

      // In one transaction, so hardly any time passes between the two.
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(
        conn,
        ['HPEXPIRE', key, '10400', 'FIELDS', '1', 'a'],
        '+QUEUED\r\n',
      )
      await expectReply(conn, ['HTTL', key, 'FIELDS', '1', 'a'], '+QUEUED\r\n')
      await expectReply(
        conn,
        ['EXEC'],
        `*2\r\n${ints(1)}${ints(valkey ? 10 : 11)}`,
      )
    })

    test('argument errors, shared with HTTL / HPTTL', async () => {
      const key = await newHash('a')
      const mismatch = valkey
        ? SYNTAX
        : '-ERR The `numfields` parameter must match the number of arguments\r\n'
      const noFields =
        '-ERR Mandatory argument FIELDS is missing or not at the right position\r\n'
      const rows: [string[], string][] = [
        [[key, 'FIELDS', '0', 'a'], valkey ? SYNTAX : NOT_POSITIVE],
        [[key, 'FIELDS', '-1', 'a'], valkey ? SYNTAX : NOT_POSITIVE],
        [[key, 'FIELDS', 'x', 'a'], valkey ? NOT_INTEGER : NOT_POSITIVE],
        [[key, 'FIELDS', '2', 'a'], mismatch],
        [[key, 'FIELDS', '1', 'a', 'b'], mismatch],
        // Valkey does not look at the keyword.
        [[key, 'NOPE', '1', 'a'], valkey ? ints(-1) : noFields],
        [[`${key}:missing`, 'NOPE', '1', 'a'], valkey ? ints(-2) : noFields],
        // Redis checks the type first, Valkey the count.
        [[str, 'FIELDS', '1', 'a'], WRONGTYPE],
        [[str, 'FIELDS', '2', 'a'], valkey ? SYNTAX : WRONGTYPE],
        [[str, 'NOPE', 'x', 'a'], valkey ? NOT_INTEGER : WRONGTYPE],
      ]
      for (const command of ['HEXPIRETIME', 'HPEXPIRETIME', 'HTTL', 'HPTTL']) {
        for (const [args, reply] of rows) {
          await expectReply(conn, [command, ...args], reply)
        }
        await expectReply(
          conn,
          [command, key, 'FIELDS', '1'],
          `-ERR wrong number of arguments for '${command.toLowerCase()}' command\r\n`,
        )
      }
    })
  })

  describe('largest expire time', { skip: !supported }, () => {
    test('HEXPIRE family at and around the bound', async () => {
      const key = await newHash('a')
      const missing = `${key}:missing`
      // [command, time, accepted by redis, accepted by valkey]
      const rows: [string, string, boolean, boolean][] = [
        ['HPEXPIREAT', REDIS_MAX, true, true],
        ['HPEXPIREAT', '70368744177664', false, true],
        ['HPEXPIREAT', '99999999999999', false, true],
        ['HPEXPIREAT', '281474976710655', false, true],
        ['HPEXPIREAT', '281474976710656', false, true],
        ['HPEXPIREAT', MAX, false, true],
        ['HEXPIREAT', '70368744177', true, true],
        ['HEXPIREAT', '70368744178', false, true],
        ['HEXPIREAT', '281474976711', false, true],
        ['HEXPIREAT', MAX_SECONDS, false, true],
        ['HEXPIREAT', '9223372036854776', false, false],
        ['HPEXPIRE', '60000000000000', true, true],
        ['HPEXPIRE', REDIS_MAX, false, true],
        ['HPEXPIRE', '99999999999999', false, true],
        ['HPEXPIRE', '9223000000000000000', false, true],
        ['HPEXPIRE', MAX, false, false],
        ['HEXPIRE', '99999999999', false, true],
        ['HEXPIRE', MAX_SECONDS, false, false],
      ]
      for (const [command, time, redis, real] of rows) {
        const accepted = valkey ? real : redis
        const error = invalidExpire(command.toLowerCase())
        const args = [time, 'FIELDS', '1', 'a']
        await expectReply(
          conn,
          [command, key, ...args],
          accepted ? ints(1) : error,
        )
        await expectReply(
          conn,
          [command, missing, ...args],
          accepted ? ints(-2) : error,
        )
      }
    })

    test('a negative expire time', async () => {
      const key = await newHash('a')
      const negative = (command: string) =>
        valkey
          ? invalidExpire(command)
          : '-ERR invalid expire time, must be >= 0\r\n'
      for (const command of ['HEXPIRE', 'HPEXPIRE', 'HEXPIREAT']) {
        await expectReply(
          conn,
          [command, key, '-1', 'FIELDS', '1', 'a'],
          negative(command.toLowerCase()),
        )
      }
      if (profile === 'redis-7.4') return
      await expectReply(
        conn,
        ['HGETEX', key, 'EX', '-1', 'FIELDS', '1', 'a'],
        negative('hgetex'),
      )
      await expectReply(
        conn,
        ['HSETEX', key, 'PX', '-1', 'FIELDS', '1', 'a', '1'],
        negative('hsetex'),
      )
    })

    test(
      'HGETEX and HSETEX take the same bound',
      { skip: profile === 'redis-7.4' },
      async () => {
        const key = await newHash('a')
        const rows: [string, string, boolean, boolean][] = [
          ['PXAT', REDIS_MAX, true, true],
          ['PXAT', '70368744177664', false, true],
          ['PXAT', MAX, false, true],
          ['EX', '281474976711', false, true],
          ['EX', MAX_SECONDS, false, false],
          ['EXAT', MAX_SECONDS, false, true],
        ]
        for (const [option, time, redis, real] of rows) {
          const accepted = valkey ? real : redis
          await expectReply(
            conn,
            ['HGETEX', key, option, time, 'FIELDS', '1', 'a'],
            accepted ? '*1\r\n$1\r\n1\r\n' : invalidExpire('hgetex'),
          )
          await expectReply(
            conn,
            ['HSETEX', key, option, time, 'FIELDS', '1', 'a', '1'],
            accepted ? ':1\r\n' : invalidExpire('hsetex'),
          )
        }
      },
    )

    test(
      'times past 2^53 are read back exactly',
      { skip: !valkey },
      async () => {
        const key = await newHash('a')
        const field = ['FIELDS', '1', 'a']
        await expectReply(conn, ['HPEXPIREAT', key, MAX, ...field], ints(1))
        await expectReply(conn, ['HPEXPIRETIME', key, ...field], ints(MAX))
        await expectReply(
          conn,
          ['HEXPIRETIME', key, ...field],
          ints('9223372036854776'),
        )
        const before = BigInt(Date.now())
        const left = await integerReply('HPTTL', key, ...field)
        const slack = BigInt(MAX) - before - left
        assert.ok(slack > -60_000n && slack < 60_000n, `off by ${slack} ms`)
        // One ms less: an earlier time is not mistaken for the same one.
        const earlier = (BigInt(MAX) - 1n).toString()
        await expectReply(
          conn,
          ['HPEXPIREAT', key, earlier, 'GT', ...field],
          ints(0),
        )
        await expectReply(
          conn,
          ['HPEXPIREAT', key, earlier, 'LT', ...field],
          ints(1),
        )
        await expectReply(conn, ['HPEXPIRETIME', key, ...field], ints(earlier))

        conn.write(commandFrame('DUMP', key))
        const dump = await conn.readRawFrame()
        const payload = dump.subarray(dump.indexOf('\r\n') + 2, -2)
        const deadline = Buffer.alloc(8)
        deadline.writeBigInt64LE(BigInt(earlier))
        assert.ok(payload.includes(deadline), payload.toString('hex'))
        const copy = `${key}:copy`
        await expectReply(conn, ['RESTORE', copy, '0', payload], '+OK\r\n')
        await expectReply(conn, ['HPEXPIRETIME', copy, ...field], ints(earlier))
      },
    )
  })

  test(
    'HSETEX option and numfields errors',
    { skip: !valkey && !redis80 },
    async () => {
      const key = await newHash('a')
      const pair = ['FIELDS', '1', 'q', '9']
      const unknown = (token: string) =>
        valkey ? SYNTAX : `-ERR unknown argument: ${token}\r\n`
      const arity = "-ERR wrong number of arguments for 'hsetex' command\r\n"
      const badCount = '-ERR invalid number of fields\r\n'
      const rows: [string[], string][] = [
        [[key, 'NX', 'EX', '100', ...pair], unknown('NX')],
        [[key, 'XX', 'EX', '100', ...pair], unknown('XX')],
        [[key, 'nx', ...pair], unknown('nx')],
        [[key, 'FOO', ...pair], unknown('FOO')],
        [[key, 'PERSIST', ...pair], unknown('PERSIST')],
        [[key, 'FNX', 'FXX', ...pair], valkey ? SYNTAX : CONDITION_CONFLICT],
        [
          [key, 'EX', '100', 'PX', '1', ...pair],
          valkey ? SYNTAX : EXPIRE_OPTION_CONFLICT,
        ],
        [
          [key, 'KEEPTTL', 'EX', '5', ...pair],
          valkey ? SYNTAX : EXPIRE_OPTION_CONFLICT,
        ],
        [[key, 'EX', ...pair], valkey ? SYNTAX : NOT_INTEGER],
        [[key, 'EX', '100', 'q', '9', 'z'], valkey ? NUMFIELDS : unknown('q')],
        [
          [key, 'EX', '100', 'FIELDS', '2', 'q', '9'],
          valkey ? NUMFIELDS : arity,
        ],
        [[key, 'FIELDS', '0', 'q', '9'], valkey ? NUMFIELDS : badCount],
        [[key, 'FIELDS', '-1', 'q', '9'], valkey ? NUMFIELDS : badCount],
        [[key, 'FIELDS', 'x', 'q', '9'], valkey ? NOT_INTEGER : badCount],
        [
          [key, 'EX', 'abc', 'FIELDS', '2', 'q', '9'],
          valkey ? NUMFIELDS : NOT_INTEGER,
        ],
        [[key, 'EX', 'abc', ...pair], NOT_INTEGER],
        // Valkey looks the key up before it reads the time.
        [[str, 'EX', 'abc', ...pair], valkey ? WRONGTYPE : NOT_INTEGER],
        [[str, 'NX', ...pair], unknown('NX')],
        [[str, ...pair], WRONGTYPE],
        // Valkey takes an option twice; the last time wins.
        [
          [key, 'PXAT', '8888888888888', 'PXAT', '9999999999999', ...pair],
          valkey ? ':1\r\n' : EXPIRE_OPTION_CONFLICT,
        ],
        [
          [key, 'FXX', 'FXX', 'FIELDS', '1', 'zz', '9'],
          valkey ? ':0\r\n' : CONDITION_CONFLICT,
        ],
        [
          [key, 'KEEPTTL', 'KEEPTTL', ...pair],
          valkey ? ':1\r\n' : EXPIRE_OPTION_CONFLICT,
        ],
      ]
      for (const [args, reply] of rows) {
        await expectReply(conn, ['HSETEX', ...args], reply)
      }
      await expectReply(
        conn,
        ['HPEXPIRETIME', key, 'FIELDS', '1', 'q'],
        ints(valkey ? 9999999999999 : -2),
      )

      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, ['HSETEX', key, 'NX', ...pair], '+QUEUED\r\n')
      await expectReply(conn, ['EXEC'], `*1\r\n${unknown('NX')}`)
    },
  )
})

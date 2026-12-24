import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, expectReplyPrefix } from '../raw-tcp/helpers'

/**
 * Argument checks of HPERSIST, the HEXPIRE family, HGETEX and HSETEX by
 * profile, and their order against the type check (#780). Checked against
 * redis-server 6.2.14, 7.4.4, 8.0.0 and valkey-server 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const valkey = profile === 'valkey-9.0'
const redis80 = profile === 'redis-8.0'
const supported = valkey || redis80 || profile === 'redis-7.4'

const SYNTAX = '-ERR syntax error\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const NUMFIELDS =
  '-ERR numfields should be greater than 0 and match the provided number of fields\r\n'
const NOT_POSITIVE = '-ERR Number of fields must be a positive integer\r\n'
const PARAM_NOT_POSITIVE =
  '-ERR Parameter `numFields` should be greater than 0\r\n'
const MISMATCH =
  '-ERR The `numfields` parameter must match the number of arguments\r\n'
const NO_FIELDS =
  '-ERR Mandatory argument FIELDS is missing or not at the right position\r\n'
const NX_CONFLICT =
  '-ERR NX and XX, GT or LT options at the same time are not compatible\r\n'
const GT_LT_CONFLICT =
  '-ERR GT and LT options at the same time are not compatible\r\n'
const NEGATIVE = '-ERR invalid expire time, must be >= 0\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'

const ints = (...values: number[]) =>
  `*${values.length}\r\n${values.map(value => `:${value}\r\n`).join('')}`
const arity = (command: string) =>
  `-ERR wrong number of arguments for '${command.toLowerCase()}' command\r\n`
const invalidExpire = (command: string) =>
  `-ERR invalid expire time in '${command.toLowerCase()}' command\r\n`

const EXPIRE_FAMILY = ['HEXPIRE', 'HPEXPIRE', 'HEXPIREAT', 'HPEXPIREAT']
const future = (command: string, seconds: number) => {
  const base = command.endsWith('AT') ? 9_000_000_000 : 0
  const time = base + seconds
  return String(command.startsWith('HP') ? time * 1000 : time)
}

/** [arguments, reply of Valkey, reply of Redis] */
type Row = [(string | Buffer)[], string | Buffer, string]

describe(`hash field TTL arguments (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  let str: string

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    str = `hta:${randomKey()}:string`
    await expectReply(conn, ['SET', str, 'x'], '+OK\r\n')
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function newHash(...fields: string[]): Promise<string> {
    const key = `hta:${randomKey()}`
    const pairs = fields.flatMap(field => [field, '1'])
    await expectReply(conn, ['HSET', key, ...pairs], `:${fields.length}\r\n`)
    return key
  }

  async function expectRows(command: string, rows: Row[]): Promise<void> {
    for (const [args, onValkey, onRedis] of rows) {
      await expectReply(conn, [command, ...args], valkey ? onValkey : onRedis)
    }
  }

  test(
    'the commands are unknown before redis 7.4 / valkey 9.0',
    { skip: supported },
    async () => {
      for (const command of ['HPERSIST', ...EXPIRE_FAMILY, 'HGETEX']) {
        await expectReplyPrefix(
          conn,
          [command, str, 'FIELDS', '1', 'a'],
          '-ERR unknown command',
        )
      }
    },
  )

  test('EXPIRE echoes an unknown option up to its first NUL', async () => {
    const redis62 = profile === 'redis-6.2'
    for (const command of ['EXPIRE', 'PEXPIRE', 'EXPIREAT', 'PEXPIREAT']) {
      for (const [option, echo] of [
        ['B\xff', 'B\xff'],
        ['B\x00D', 'B'],
      ]) {
        await expectReply(
          conn,
          [command, str, '100', Buffer.from(option, 'latin1')],
          redis62
            ? arity(command)
            : Buffer.from(`-ERR Unsupported option ${echo}\r\n`, 'latin1'),
        )
      }
    }
  })

  describe('HPERSIST', { skip: !supported }, () => {
    test('argument errors', async () => {
      const key = await newHash('a')
      const missing = `${key}:missing`
      await expectRows('HPERSIST', [
        [[key, 'FIELDS', '1', 'a'], ints(-1), ints(-1)],
        [[missing, 'FIELDS', '1', 'a'], ints(-2), ints(-2)],
        [[key, 'FIELDS', '2', 'a'], NUMFIELDS, MISMATCH],
        [[key, 'FIELDS', '1', 'a', 'b'], NUMFIELDS, MISMATCH],
        [[missing, 'FIELDS', '2', 'a'], NUMFIELDS, MISMATCH],
        [[key, 'FIELDS', '0', 'a'], NUMFIELDS, NOT_POSITIVE],
        [[key, 'FIELDS', '-1', 'a'], NUMFIELDS, NOT_POSITIVE],
        [[key, 'FIELDS', 'x', 'a'], NOT_INTEGER, NOT_POSITIVE],
        // Valkey does not look at the keyword.
        [[key, 'NOPE', '1', 'a'], ints(-1), NO_FIELDS],
        [[key, 'FIELDS', '1'], arity('HPERSIST'), arity('HPERSIST')],
      ])
    })

    test('a key of another type', async () => {
      await expectRows('HPERSIST', [
        // Valkey starts the array before it looks the key up.
        [[str, 'FIELDS', '1', 'a'], `*1\r\n${WRONGTYPE}`, WRONGTYPE],
        [[str, 'NOPE', '1', 'a'], `*1\r\n${WRONGTYPE}`, WRONGTYPE],
        [[str, 'FIELDS', '2', 'a'], NUMFIELDS, WRONGTYPE],
        [[str, 'FIELDS', 'x', 'a'], NOT_INTEGER, WRONGTYPE],
      ])
    })

    test(
      'on valkey the array of a wrong type is short of its count',
      { skip: !valkey },
      async () => {
        // The next replies are what a client reads as the missing elements.
        conn.write(
          Buffer.concat([
            commandFrame('HPERSIST', str, 'FIELDS', '3', 'a', 'b', 'c'),
            commandFrame('PING'),
          ]),
        )
        await expectReply(
          conn,
          ['ECHO', 'end'],
          `*3\r\n${WRONGTYPE}+PONG\r\n$3\r\nend\r\n`,
        )
      },
    )

    test('a wrong type inside MULTI', async () => {
      const args = ['HPERSIST', str, 'FIELDS', '1', 'a']
      const reply = valkey ? `*1\r\n${WRONGTYPE}` : WRONGTYPE
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, args, '+QUEUED\r\n')
      await expectReply(conn, ['PING'], '+QUEUED\r\n')
      await expectReply(conn, ['EXEC'], `*2\r\n${reply}+PONG\r\n`)
    })

    test('a wrong type from redis.pcall', async () => {
      const script = "return redis.pcall('HPERSIST', KEYS[1], 'FIELDS', 1, 'a')"
      const reply = valkey ? `*1\r\n${WRONGTYPE}` : WRONGTYPE
      await expectReply(conn, ['EVAL', script, '1', str], reply)
    })

    test(
      'a wrong type from redis.call',
      { todo: valkey && 'an error inside an array reply (#540)' },
      async () => {
        const script =
          "return redis.call('HPERSIST', KEYS[1], 'FIELDS', 1, 'a')"
        if (valkey) {
          // An error inside an array does not raise.
          const reply = `*1\r\n${WRONGTYPE}`
          await expectReply(conn, ['EVAL', script, '1', str], reply)
          return
        }
        await expectReplyPrefix(
          conn,
          ['EVAL', script, '1', str],
          '-WRONGTYPE Operation against a key',
        )
      },
    )

    test('a script goes on after a wrong type from redis.pcall', async () => {
      const script =
        "redis.pcall('HPERSIST', KEYS[1], 'FIELDS', 1, 'a') return 'after'"
      await expectReply(conn, ['EVAL', script, '1', str], '$5\r\nafter\r\n')
    })
  })

  describe('HEXPIRE family', { skip: !supported }, () => {
    test('numfields and FIELDS errors', async () => {
      const key = await newHash('a')
      for (const command of EXPIRE_FAMILY) {
        const time = future(command, 100)
        await expectRows(command, [
          [[key, time, 'FIELDS', '2', 'a'], NUMFIELDS, MISMATCH],
          [[key, time, 'FIELDS', '1', 'a', 'b'], NUMFIELDS, MISMATCH],
          [[key, time, 'FIELDS', '0', 'a'], NUMFIELDS, PARAM_NOT_POSITIVE],
          [[key, time, 'FIELDS', '-1', 'a'], NUMFIELDS, PARAM_NOT_POSITIVE],
          [[key, time, 'FIELDS', 'x', 'a'], NOT_INTEGER, PARAM_NOT_POSITIVE],
          [[key, time, 'NOPE', '1', 'a'], NUMFIELDS, NO_FIELDS],
          [[key, time, 'a', 'b', 'FIELDS'], NUMFIELDS, NO_FIELDS],
          [[key, 'abc', 'FIELDS', '2', 'a'], NUMFIELDS, NOT_INTEGER],
          [[key, 'abc', 'FIELDS', '1', 'a'], NOT_INTEGER, NOT_INTEGER],
          [[key, 'FIELDS', 'FIELDS', '1', 'a'], NOT_INTEGER, NOT_INTEGER],
          [[key, time, 'FIELDS', '1'], arity(command), arity(command)],
        ])
      }
    })

    test('options', async () => {
      for (const command of EXPIRE_FAMILY) {
        const key = await newHash('a')
        const field = ['FIELDS', '1', 'a']
        const at = (seconds: number) => future(command, seconds)
        await expectRows(command, [
          [[key, at(100), 'NX', 'XX', ...field], NX_CONFLICT, NO_FIELDS],
          [[key, at(100), 'NX', 'GT', ...field], NX_CONFLICT, NO_FIELDS],
          [[key, at(100), 'LT', 'NX', ...field], NX_CONFLICT, NO_FIELDS],
          [[key, at(100), 'GT', 'LT', ...field], GT_LT_CONFLICT, NO_FIELDS],
          [
            [key, at(100), 'NX', 'XX', 'Bad', ...field],
            '-ERR Unsupported option Bad\r\n',
            NO_FIELDS,
          ],
          [
            [key, at(100), Buffer.from('B\xff', 'latin1'), ...field],
            Buffer.from('-ERR Unsupported option B\xff\r\n', 'latin1'),
            NO_FIELDS,
          ],
          [
            [key, at(100), 'B\x00D', ...field],
            '-ERR Unsupported option B\r\n',
            NO_FIELDS,
          ],
          // Both of a pair apply: there is no TTL to be greater than.
          [[key, at(100), 'XX', 'GT', ...field], ints(0), NO_FIELDS],
          [[key, at(100), 'xx', 'lt', ...field], ints(0), NO_FIELDS],
          [[key, at(100), 'NX', 'NX', ...field], ints(1), NO_FIELDS],
        ])
        await expectReply(conn, [command, key, at(100), ...field], ints(1))
        await expectRows(command, [
          [[key, at(50), 'XX', 'GT', ...field], ints(0), NO_FIELDS],
          [[key, at(200), 'XX', 'GT', ...field], ints(1), NO_FIELDS],
          [[key, at(300), 'XX', 'LT', ...field], ints(0), NO_FIELDS],
          [[key, at(150), 'LT', 'XX', ...field], ints(1), NO_FIELDS],
        ])
      }
    })

    test('a time already past, with a condition', async () => {
      for (const command of EXPIRE_FAMILY) {
        // Valkey deletes the field without looking at the condition.
        const key = await newHash('a', 'b')
        await expectRows(command, [
          [[key, '0', 'GT', 'FIELDS', '1', 'a'], ints(2), ints(0)],
          [
            [key, '0', 'XX', 'FIELDS', '2', 'b', 'no'],
            ints(2, -2),
            ints(0, -2),
          ],
        ])
      }
    })

    test('a key of another type', async () => {
      for (const command of EXPIRE_FAMILY) {
        const time = future(command, 100)
        await expectRows(command, [
          [[str, time, 'FIELDS', '1', 'a'], WRONGTYPE, WRONGTYPE],
          [[str, time, 'FIELDS', '2', 'a'], NUMFIELDS, WRONGTYPE],
          [[str, 'abc', 'FIELDS', '1', 'a'], NOT_INTEGER, WRONGTYPE],
          [[str, '-1', 'FIELDS', '1', 'a'], invalidExpire(command), WRONGTYPE],
        ])
      }
    })
  })

  describe('HGETEX', { skip: !valkey && !redis80 }, () => {
    const value = '*1\r\n$1\r\n1\r\n'

    test('argument errors', async () => {
      const key = await newHash('a')
      const missing = `${key}:missing`
      const field = ['FIELDS', '1', 'a']
      await expectRows('HGETEX', [
        [[key, 'FIELDS', '2', 'a'], NUMFIELDS, MISMATCH],
        [[key, 'FIELDS', '1', 'a', 'b'], NUMFIELDS, MISMATCH],
        [[key, 'FIELDS', '0', 'a'], NUMFIELDS, NOT_POSITIVE],
        [[key, 'FIELDS', 'x', 'a'], NOT_INTEGER, NOT_POSITIVE],
        [[key, 'NOPE', '1', 'a'], NUMFIELDS, NO_FIELDS],
        [[key, 'BAD', ...field], SYNTAX, NO_FIELDS],
        [[key, 'KEEPTTL', ...field], SYNTAX, NO_FIELDS],
        [[key, 'FNX', ...field], SYNTAX, NO_FIELDS],
        [[key, 'EX', '5', 'PX', '6', ...field], SYNTAX, NO_FIELDS],
        [[key, 'EX', '5', 'PERSIST', ...field], SYNTAX, NO_FIELDS],
        [[key, 'PERSIST', 'EX', '5', ...field], SYNTAX, NO_FIELDS],
        [[key, 'EX', ...field], SYNTAX, NOT_INTEGER],
        [[key, 'EX', 'abc', 'FIELDS', '2', 'a'], NUMFIELDS, NOT_INTEGER],
        [[key, 'EX', 'abc', ...field], NOT_INTEGER, NOT_INTEGER],
        [[key, 'EX', '-1', ...field], invalidExpire('HGETEX'), NEGATIVE],
        [[missing, 'EX', '-1', ...field], invalidExpire('HGETEX'), NEGATIVE],
        // Redis reads the time before the rest.
        [[missing, 'EX', '-1', 'FIELDS', '2', 'a'], NUMFIELDS, NEGATIVE],
        [[key, 'EX', '-1', 'NOPE', '1', 'a'], NUMFIELDS, NEGATIVE],
        [[key, 'FIELDS', '1'], arity('HGETEX'), arity('HGETEX')],
      ])
    })

    test('options given twice', async () => {
      const key = await newHash('a')
      const field = ['FIELDS', '1', 'a']
      await expectRows('HGETEX', [
        [
          [key, 'EXAT', '9000000001', 'exat', '9000000002', ...field],
          value,
          NO_FIELDS,
        ],
      ])
      await expectReply(
        conn,
        ['HEXPIRETIME', key, ...field],
        ints(valkey ? 9000000002 : -1),
      )
      await expectRows('HGETEX', [
        [[key, 'PERSIST', 'PERSIST', ...field], value, NO_FIELDS],
      ])
      await expectReply(conn, ['HEXPIRETIME', key, ...field], ints(-1))
    })

    test('a key of another type', async () => {
      const field = ['FIELDS', '1', 'a']
      await expectRows('HGETEX', [
        [[str, ...field], WRONGTYPE, WRONGTYPE],
        [[str, 'EX', '-1', ...field], WRONGTYPE, WRONGTYPE],
        [[str, 'PX', '-1', ...field], WRONGTYPE, WRONGTYPE],
        [[str, 'EX', 'abc', ...field], WRONGTYPE, WRONGTYPE],
        [[str, 'EX', '9223372036854775807', ...field], WRONGTYPE, WRONGTYPE],
        [[str, 'FIELDS', '2', 'a'], NUMFIELDS, WRONGTYPE],
        [[str, 'FIELDS', 'x', 'a'], NOT_INTEGER, WRONGTYPE],
        [[str, 'BAD', ...field], SYNTAX, WRONGTYPE],
        [[str, 'NOPE', '1', 'a'], NUMFIELDS, WRONGTYPE],
      ])
    })
  })

  describe('HSETEX', { skip: !valkey && !redis80 }, () => {
    test('the reply for a time already past', async () => {
      const key = await newHash('a', 'b', 'c', 'keep')
      // Valkey replies 1 only when it deleted as many fields as were given.
      await expectRows('HSETEX', [
        [[key, 'EX', '0', 'FIELDS', '1', 'no', '9'], ':0\r\n', ':1\r\n'],
        [[key, 'EX', '0', 'FIELDS', '1', 'a', '9'], ':1\r\n', ':1\r\n'],
        [
          [key, 'EX', '0', 'FIELDS', '2', 'b', '9', 'no', '9'],
          ':0\r\n',
          ':1\r\n',
        ],
        [
          [key, 'EX', '0', 'FIELDS', '2', 'c', '1', 'c', '2'],
          ':0\r\n',
          ':1\r\n',
        ],
      ])
      await expectReply(conn, ['HKEYS', key], '*1\r\n$4\r\nkeep\r\n')
    })

    test('the largest numfields', async () => {
      const key = await newHash('a')
      const badCount = '-ERR invalid number of fields\r\n'
      await expectRows('HSETEX', [
        [[key, 'FIELDS', '2147483647', 'a', '1'], NUMFIELDS, arity('HSETEX')],
        [[key, 'FIELDS', '2147483648', 'a', '1'], NUMFIELDS, badCount],
      ])
    })
  })
})

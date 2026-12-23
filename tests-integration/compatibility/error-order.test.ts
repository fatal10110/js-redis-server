import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * Which error a command with several wrong arguments answers (#868). Checked
 * against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server
 * 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const redis62 = profile === 'redis-6.2'
const redis80 = profile === 'redis-8.0'
const valkey90 = profile === 'valkey-9.0'
const hexpireOnRedis = redis80 || profile === 'redis-7.4'

const SYNTAX = '-ERR syntax error\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const BAD_COUNT = '-ERR count should be greater than 0\r\n'
const BAD_NUMKEYS = '-ERR numkeys should be greater than 0\r\n'
const BAD_TIMEOUT = '-ERR timeout is not a float or out of range\r\n'
const NEGATIVE_TIMEOUT = '-ERR timeout is negative\r\n'
const BAD_DB = '-ERR DB index is out of range\r\n'
const NX_CONFLICT =
  '-ERR NX and XX, GT or LT options at the same time are not compatible\r\n'
const GT_LT_CONFLICT =
  '-ERR GT and LT options at the same time are not compatible\r\n'
const NEGATIVE_TIME = '-ERR invalid expire time, must be >= 0\r\n'
const NUMFIELDS =
  '-ERR numfields should be greater than 0 and match the provided number of fields\r\n'
const MISMATCH =
  '-ERR The `numfields` parameter must match the number of arguments\r\n'
const NOT_POSITIVE = '-ERR Number of fields must be a positive integer\r\n'
const NO_FIELDS =
  '-ERR Mandatory argument FIELDS is missing or not at the right position\r\n'
const EXPIRE_OPTION_CONFLICT =
  '-ERR Only one of EX, PX, EXAT, PXAT or KEEPTTL arguments can be specified\r\n'
const CONDITION_CONFLICT =
  '-ERR Only one of FXX or FNX arguments can be specified\r\n'

const INT64_MAX = '9223372036854775807'

const arity = (command: string) =>
  `-ERR wrong number of arguments for '${command.toLowerCase()}' command\r\n`
const badTime = (command: string) =>
  `-ERR invalid expire time in '${command.toLowerCase()}' command\r\n`

describe(`error order (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  const prefix = `error-order:${randomKey()}`
  const missing = `${prefix}:missing`
  const str = `${prefix}:string`
  const list = `${prefix}:list`
  const hash = `${prefix}:hash`

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    await expectReply(conn, ['SET', str, 'x'], '+OK\r\n')
    await expectReply(conn, ['RPUSH', list, 'a', 'b'], ':2\r\n')
    await expectReply(conn, ['HSET', hash, 'a', '1'], ':1\r\n')
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function expectRows(rows: [string[], string][]): Promise<void> {
    for (const [args, reply] of rows) await expectReply(conn, args, reply)
  }

  for (const [command, side] of [
    ['LMPOP', 'LEFT'],
    ['ZMPOP', 'MIN'],
  ]) {
    test(
      `${command} and B${command} arguments`,
      { skip: redis62 },
      async () => {
        const blocking = `B${command}`
        await expectRows([
          [[command, '1', missing, side, 'COUNT', '0', 'x'], BAD_COUNT],
          [[command, '1', missing, side, 'COUNT', 'abc', 'x'], BAD_COUNT],
          [[command, '1', missing, side, 'COUNT', '1', 'x'], SYNTAX],
          [[command, '1', missing, side, 'COUNT', '1', 'COUNT', '0'], SYNTAX],
          [[command, '1', missing, side, 'COUNT'], SYNTAX],
          // The timeout is read last, but before the keys.
          [[blocking, 'abc', '1', missing, side, 'COUNT', '0'], BAD_COUNT],
          [[blocking, 'abc', '0', missing, side], BAD_NUMKEYS],
          [[blocking, '-1', '0', missing, side], BAD_NUMKEYS],
          [[blocking, '-1', '1', missing, 'NOPE'], SYNTAX],
          [[blocking, 'abc', '2', missing, side], SYNTAX],
          [[blocking, '-1', '1', missing, side, 'COUNT', '1', 'x'], SYNTAX],
          [[blocking, 'abc', '1', str, side], BAD_TIMEOUT],
          [[blocking, '-1', '1', str, side], NEGATIVE_TIMEOUT],
        ])
      },
    )
  }

  test('LPOS COUNT and MAXLEN', async () => {
    for (const option of ['COUNT', 'MAXLEN']) {
      const negative = `-ERR ${option} can't be negative\r\n`
      await expectRows([
        [['LPOS', list, 'a', option, 'abc'], negative],
        [['LPOS', list, 'a', option, '-1'], negative],
        [['LPOS', list, 'a', option, '99999999999999999999'], negative],
        [['LPOS', list, 'a', option, 'abc', 'x'], negative],
        [['LPOS', str, 'a', option, 'abc'], negative],
      ])
    }
    await expectReply(conn, ['LPOS', list, 'a', 'RANK', 'abc'], NOT_INTEGER)
  })

  test('too many arguments', async () => {
    await expectRows([
      [['GEODIST', missing, 'a', 'b', 'km', 'x'], SYNTAX],
      [['GEODIST', missing, 'a', 'b', 'x', 'y'], SYNTAX],
      [['GEODIST', str, 'a', 'b', 'km', 'x'], SYNTAX],
    ])
    for (const command of ['LPOP', 'RPOP']) {
      await expectRows([
        [[command, list, '-1', 'x'], arity(command)],
        [[command, list, 'abc', 'x'], arity(command)],
        [[command, str, '1', 'x'], arity(command)],
        [
          [command, list, '-1'],
          '-ERR value is out of range, must be positive\r\n',
        ],
      ])
    }
  })

  test('COPY checks each DB as it reads it', async () => {
    const copy = `${prefix}:copy`
    await expectRows([
      [['COPY', str, copy, 'DB', '99', 'x'], BAD_DB],
      [['COPY', str, copy, 'DB', '-1', 'x'], BAD_DB],
      [['COPY', missing, copy, 'REPLACE', 'DB', '99', 'x'], BAD_DB],
      [['COPY', str, copy, 'DB', '99', 'DB', '1'], BAD_DB],
      [['COPY', str, copy, 'DB', '99', 'DB', 'abc'], BAD_DB],
      [['COPY', str, copy, 'DB', 'abc', 'x'], NOT_INTEGER],
      [['COPY', str, copy, 'x', 'DB', '99'], SYNTAX],
      [['COPY', str, copy, 'DB'], SYNTAX],
      [['COPY', str, str, 'DB', '99'], BAD_DB],
      [['EXISTS', copy], ':0\r\n'],
    ])
  })

  test('the EXPIRE family reads every option first', async () => {
    const unsupported = '-ERR Unsupported option c\r\n'
    for (const command of ['EXPIRE', 'PEXPIRE', 'EXPIREAT', 'PEXPIREAT']) {
      const rows: [string[], string][] = [
        [['1', 'NX', 'XX', 'c'], unsupported],
        [['1', 'GT', 'LT', 'c'], unsupported],
        [['abc', 'NX', 'XX', 'c'], unsupported],
        [['1', 'GT', 'LT', 'NX'], NX_CONFLICT],
        [['1', 'NX', 'XX'], NX_CONFLICT],
        [['1', 'XX', 'GT', 'LT'], GT_LT_CONFLICT],
      ]
      for (const [args, reply] of rows) {
        await expectReply(
          conn,
          [command, str, ...args],
          redis62 ? arity(command) : reply,
        )
      }
    }
  })

  test(
    'the HEXPIRE family reads the time first on redis',
    { skip: !hexpireOnRedis && !valkey90 },
    async () => {
      for (const command of [
        'HEXPIRE',
        'HPEXPIRE',
        'HEXPIREAT',
        'HPEXPIREAT',
      ]) {
        const rows: [string[], string, string][] = [
          [[hash, '-1', 'FIELDS', '3', 'a', 'b'], NEGATIVE_TIME, NUMFIELDS],
          [[missing, '-1', 'FIELDS', '3', 'a', 'b'], NEGATIVE_TIME, NUMFIELDS],
          [[hash, '-1', 'FIELDS', '0', 'a'], NEGATIVE_TIME, NUMFIELDS],
          [
            [hash, '-1', 'NX', 'LT', 'FIELDS', '1', 'a'],
            NEGATIVE_TIME,
            NX_CONFLICT,
          ],
          [
            [hash, INT64_MAX, 'FIELDS', '3', 'a', 'b'],
            badTime(command),
            NUMFIELDS,
          ],
          [
            [hash, INT64_MAX, 'NX', 'LT', 'FIELDS', '1', 'a'],
            badTime(command),
            NX_CONFLICT,
          ],
          [[str, '-1', 'FIELDS', '3', 'a'], WRONGTYPE, NUMFIELDS],
        ]
        for (const [args, onRedis, onValkey] of rows) {
          await expectReply(
            conn,
            [command, ...args],
            valkey90 ? onValkey : onRedis,
          )
        }
      }
    },
  )

  test(
    'HGETDEL checks the type before the fields',
    { skip: !redis80 },
    async () => {
      await expectRows([
        [['HGETDEL', str, 'FIELDS', '01', 'a'], WRONGTYPE],
        [['HGETDEL', str, 'FIELDS', '2', 'a'], WRONGTYPE],
        [['HGETDEL', str, 'FIELDS', '0', 'a'], WRONGTYPE],
        [['HGETDEL', str, 'NOPE', '1', 'a'], WRONGTYPE],
        [['HGETDEL', str, 'FIELDS', '1'], arity('HGETDEL')],
        [['HGETDEL', hash, 'FIELDS', '2', 'a'], MISMATCH],
        [['HGETDEL', missing, 'FIELDS', '0', 'a'], NOT_POSITIVE],
        [['HGETDEL', hash, 'NOPE', '1', 'a'], NO_FIELDS],
      ])
    },
  )

  test('HSETEX reads its arguments in order', { skip: !redis80 }, async () => {
    const pair = ['FIELDS', '1', 'a', '1']
    const overflow = badTime('HSETEX')
    const rows: [string[], string][] = [
      [[hash, 'PX', INT64_MAX, 'EX', '100', ...pair], overflow],
      [[hash, 'EXAT', INT64_MAX, 'FIELDS', '1', 'b'], overflow],
      [[hash, 'EXAT', INT64_MAX, 'FIELDS', 'x', 'a', '1'], overflow],
      [[hash, 'PX', '-1', 'FIELDS', 'x', 'a', '1'], NEGATIVE_TIME],
      [[hash, 'PX', '-1', 'FIELDS', '2', 'a', '1'], NEGATIVE_TIME],
      [[str, 'PX', '-1', 'FIELDS', '2', 'a', '1'], NEGATIVE_TIME],
      [[hash, 'EX', '-1', 'FNX', 'FNX', ...pair], NEGATIVE_TIME],
      [[hash, 'PX', '-1', 'BOGUS', ...pair], NEGATIVE_TIME],
      [[hash, 'EX', 'abc', 'FIELDS', '2', 'a', '1'], NOT_INTEGER],
      [[hash, 'EX', '100', 'PX', '-1', ...pair], EXPIRE_OPTION_CONFLICT],
      [[hash, 'KEEPTTL', 'PX', '-1', ...pair], EXPIRE_OPTION_CONFLICT],
      [[hash, 'FNX', 'FNX', 'EX', '-1', ...pair], CONDITION_CONFLICT],
      [
        [hash, 'BOGUS', 'PX', '-1', ...pair],
        '-ERR unknown argument: BOGUS\r\n',
      ],
      // Too few arguments after FIELDS come before a bad count.
      [[hash, 'EX', '100', 'FIELDS', 'x'], arity('HSETEX')],
      [[hash, 'EX', '100', 'FIELDS', 'x', 'a'], arity('HSETEX')],
      [[hash, 'FNX', 'KEEPTTL', 'EX'], arity('HSETEX')],
      [[str, 'EX', '1', 'FIELDS', '2', 'a', '1'], arity('HSETEX')],
      [[str, 'EX', '1', ...pair], WRONGTYPE],
    ]
    for (const [args, reply] of rows) {
      await expectReply(conn, ['HSETEX', ...args], reply)
    }
    await expectReply(conn, ['HGETALL', hash], '*2\r\n$1\r\na\r\n$1\r\n1\r\n')
  })

  test('inside MULTI the errors come from EXEC', async () => {
    const rows: [string[], string][] = [
      [['LPOP', list, '-1', 'x'], arity('LPOP')],
      [['COPY', str, missing, 'DB', '99', 'x'], BAD_DB],
      [['GEODIST', missing, 'a', 'b', 'x', 'y'], SYNTAX],
    ]
    if (redis80) {
      rows.push(
        [['HGETDEL', str, 'FIELDS', '2', 'a'], WRONGTYPE],
        [['HSETEX', str, 'PX', '-1', 'FIELDS', '2', 'a', '1'], NEGATIVE_TIME],
      )
    }
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    for (const [args] of rows) await expectReply(conn, args, '+QUEUED\r\n')
    const replies = rows.map(([, reply]) => reply).join('')
    await expectReply(conn, ['EXEC'], `*${rows.length}\r\n${replies}`)
  })
})

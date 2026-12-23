import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * `stringmatchlen()` through COMMAND LIST FILTERBY PATTERN, CONFIG GET and
 * FUNCTION LIST (nocase) and HSCAN MATCH (case-sensitive): character classes,
 * escapes, and ranges that compare signed bytes (#749). Checked against
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
/** Redis 6.2 has neither COMMAND LIST nor FUNCTION. */
const skip = profile === 'redis-6.2'

const EMPTY = '*0\r\n'
const SET = '*1\r\n$3\r\nset\r\n'

/** One byte per character, so `\xff` is the byte 0xff. */
const bytes = (text: string) => Buffer.from(text, 'latin1')

const byPattern = (pattern: string) => [
  'COMMAND',
  'LIST',
  'FILTERBY',
  'PATTERN',
  bytes(pattern),
]

describe(`Glob classes and signed ranges (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  async function reply(...args: (string | Buffer)[]): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  test(
    'COMMAND LIST FILTERBY PATTERN is a case-insensitive Redis glob',
    { skip },
    async () => {
      for (const pattern of [
        'SE?',
        '[s]et',
        '[S]ET',
        'se[s-u]',
        'se[S-U]',
        'se[^a-su-z]',
        'se[t',
        '\\set',
        '\\Set',
        '[\\s]et',
      ]) {
        await expectReply(conn, byPattern(pattern), SET)
      }
      await expectReply(
        conn,
        byPattern('client|[i]d'),
        '*1\r\n$9\r\nclient|id\r\n',
      )

      for (const pattern of [
        '',
        '.et',
        '[]et',
        's[e',
        'get[',
        'set\\',
        // An escaped class member is compared without folding.
        '[\\S]et',
      ]) {
        await expectReply(conn, byPattern(pattern), EMPTY)
      }
    },
  )

  test(
    'COMMAND LIST FILTERBY PATTERN with several matches and high bytes',
    { skip },
    async () => {
      // The order of the names differs per server.
      const either = [
        '*2\r\n$3\r\nset\r\n$3\r\nget\r\n',
        '*2\r\n$3\r\nget\r\n$3\r\nset\r\n',
      ]
      for (const pattern of [
        '[^]et',
        '[^\\S]et',
        '[\xff-t]et',
        '[t-\xff]et',
        '[^\x80-t]et',
        '[^\x80-\xff]et',
      ]) {
        const names = await reply(...byPattern(pattern))
        assert.ok(either.includes(names), JSON.stringify([pattern, names]))
      }

      // tolower() moves every high byte but 0xff above the letters.
      for (const pattern of [
        '[a-\xff]et',
        '[\x80-t]et',
        '[\xc1-t]et',
        '[\xfe-t]et',
        '[\x80-\xff]et',
      ]) {
        await expectReply(conn, byPattern(pattern), EMPTY)
      }
    },
  )

  test(
    'COMMAND LIST FILTERBY PATTERN in MULTI and from a script',
    { skip },
    async () => {
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, byPattern('[s]et'), '+QUEUED\r\n')
      await expectReply(conn, ['EXEC'], `*1\r\n${SET}`)
      await expectReply(
        conn,
        [
          'EVAL',
          "return redis.pcall('COMMAND','LIST','FILTERBY','PATTERN','[s]et')",
          '0',
        ],
        SET,
      )
    },
  )

  test('a case-sensitive class range compares signed bytes', async () => {
    const key = `glob:${randomKey()}`
    await expectReply(
      conn,
      ['HSET', key, bytes('\xff'), '1', 'b', '2', 'B', '3'],
      ':3\r\n',
    )

    const high = '$1\r\n\xff\r\n$1\r\n1\r\n'
    const lower = '$1\r\nb\r\n$1\r\n2\r\n'
    const upper = '$1\r\nB\r\n$1\r\n3\r\n'
    try {
      for (const [pattern, items] of [
        ['[a-\xff]', `*4\r\n${high}${upper}`],
        ['[\xff-a]', `*4\r\n${high}${upper}`],
        ['[^a-\xff]', `*2\r\n${lower}`],
        ['[\x80-\xff]', `*2\r\n${high}`],
        ['[\x80-z]', `*6\r\n${high}${lower}${upper}`],
      ]) {
        await expectReply(
          conn,
          ['HSCAN', key, '0', 'MATCH', bytes(pattern)],
          bytes(`*2\r\n$1\r\n0\r\n${items}`),
        )
      }
    } finally {
      await expectReply(conn, ['DEL', key], ':1\r\n')
    }
  })

  test('CONFIG GET matches as nocase does', async () => {
    const maxmemory = await reply('CONFIG', 'GET', 'maxmemory')
    assert.match(maxmemory, /^\*2\r\n\$9\r\nmaxmemory\r\n/)

    for (const pattern of [
      '[m]axmemory',
      '[M]AXMEMORY',
      '[\\m]axmemory',
      '[\xff-t]axmemory',
    ]) {
      await expectReply(conn, ['CONFIG', 'GET', bytes(pattern)], maxmemory)
    }
    for (const pattern of ['[\\M]axmemory', '[\x80-t]axmemory']) {
      await expectReply(conn, ['CONFIG', 'GET', bytes(pattern)], EMPTY)
    }
  })

  test(
    'FUNCTION LIST LIBRARYNAME folds an escape only outside a class',
    { skip },
    async () => {
      const id = randomKey()
      const library = `gl${id}`
      const code = `#!lua name=${library}\nredis.register_function('f${id}', function() return 1 end)`
      await expectReply(
        conn,
        ['FUNCTION', 'LOAD', code],
        `$${library.length}\r\n${library}\r\n`,
      )

      try {
        for (const pattern of [`\\Gl${id}`, `[\\g]l${id}`, `[\xff-t]l${id}`]) {
          const listed = await reply(
            'FUNCTION',
            'LIST',
            'LIBRARYNAME',
            bytes(pattern),
          )
          assert.ok(
            listed.startsWith('*1\r\n') && listed.includes(library),
            JSON.stringify([pattern, listed]),
          )
        }
        for (const pattern of [`[\\G]l${id}`, `[A-\xff]l${id}`]) {
          await expectReply(
            conn,
            ['FUNCTION', 'LIST', 'LIBRARYNAME', bytes(pattern)],
            EMPTY,
          )
        }
      } finally {
        await expectReply(conn, ['FUNCTION', 'DELETE', library], '+OK\r\n')
      }
    },
  )
})

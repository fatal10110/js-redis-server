import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * DECRBY by the lowest int64, which has no negation (#872). From Redis 7.0 it
 * is refused before the key is read (redis@7.0.0 t_string.c:647); 6.2 negates
 * it to itself and adds it (redis@6.2.14 t_string.c:638). Checked against
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'

const MIN = '-9223372036854775808'
const REFUSED = '-ERR decrement would overflow\r\n'

describe(`DECRBY by INT64_MIN (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  test('adds it on 6.2, is refused later', async () => {
    const rows: [string | undefined, string][] = [
      [undefined, `:${MIN}\r\n`],
      ['0', `:${MIN}\r\n`],
      ['5', ':-9223372036854775803\r\n'],
      ['9223372036854775807', ':-1\r\n'],
      ['-5', '-ERR increment or decrement would overflow\r\n'],
      ['abc', '-ERR value is not an integer or out of range\r\n'],
    ]
    for (const [value, reply] of rows) {
      const key = randomKey()
      if (value !== undefined) await send(conn, ['SET', key, value])
      await expectReply(conn, ['DECRBY', key, MIN], legacy ? reply : REFUSED)
    }

    const list = randomKey()
    await send(conn, ['RPUSH', list, 'a'])
    await expectReply(
      conn,
      ['DECRBY', list, MIN],
      legacy
        ? '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
        : REFUSED,
    )
  })

  test('in a transaction and from a script', async () => {
    const reply = legacy ? `:${MIN}\r\n` : REFUSED
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, ['DECRBY', randomKey(), MIN], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*1\r\n${reply}`)
    await expectReply(
      conn,
      [
        'EVAL',
        "return redis.pcall('DECRBY', KEYS[1], ARGV[1])",
        '1',
        randomKey(),
        MIN,
      ],
      reply,
    )
  })
})

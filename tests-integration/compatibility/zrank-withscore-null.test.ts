import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * ZRANK / ZREVRANK of a missing key or member: a null array in RESP2 with
 * WITHSCORE (redis@7.2.4 t_zset.c:3829-3849), a null bulk string without it
 * (#870). WITHSCORE is Redis 7.2 / Valkey 7.2. Checked against redis-server
 * 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const hasWithScore = !['redis-6.2', 'redis-7.0'].includes(profile)

describe(`ZRANK WITHSCORE misses (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  for (const command of ['ZRANK', 'ZREVRANK']) {
    test(command, async () => {
      const key = randomKey()
      await send(conn, ['ZADD', key, '1', 'a'])
      const arity = `-ERR wrong number of arguments for '${command.toLowerCase()}' command\r\n`
      const misses = [
        [command, key, 'nope'],
        [command, randomKey(), 'a'],
      ]

      for (const miss of misses) {
        const withScore = [...miss, 'WITHSCORE']
        await expectReply(conn, miss, '$-1\r\n')
        await expectReply(conn, withScore, hasWithScore ? '*-1\r\n' : arity)
        if (!hasWithScore) continue

        await expectReply(conn, ['MULTI'], '+OK\r\n')
        await expectReply(conn, withScore, '+QUEUED\r\n')
        await expectReply(conn, ['EXEC'], '*1\r\n*-1\r\n')
        // Lua has one null, which goes out as a bulk string.
        await expectReply(
          conn,
          [
            'EVAL',
            'return redis.pcall(ARGV[1], KEYS[1], ARGV[2], ARGV[3])',
            '1',
            miss[1],
            command,
            miss[2],
            'WITHSCORE',
          ],
          '$-1\r\n',
        )
      }
      if (!hasWithScore) return

      await expectReply(
        conn,
        [command, key, 'a', 'WITHSCORE'],
        '*2\r\n:0\r\n$1\r\n1\r\n',
      )
      await send(conn, ['HELLO', '3'])
      for (const miss of misses) {
        await expectReply(conn, [...miss, 'WITHSCORE'], '_\r\n')
      }
      await send(conn, ['HELLO', '2'])
    })
  }
})

import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * LIMIT with a range by rank (#707). Real zrangeGenericCommand() refuses it
 * only when the count is not -1, its "no LIMIT given" value: `LIMIT 5 -1` is
 * accepted and does nothing, offset included.
 *
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()

const LIMIT_ERROR =
  '-ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX\r\n'

function bulks(...values: string[]): string {
  const items = values.map(v => `$${Buffer.byteLength(v)}\r\n${v}\r\n`)
  return `*${values.length}\r\n${items.join('')}`
}

describe(`Raw TCP ZRANGE by rank with LIMIT (${testRunner.getBackendName()})`, () => {
  let conn: RawRedisConnection
  let key: string

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    key = randomKey('zrange-limit')
    await expectReply(conn, ['ZADD', key, '1', 'a', '2', 'b'], ':2\r\n')
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  function range(options: string): string[] {
    return ['ZRANGE', key, '0', '-1', ...options.split(' ')]
  }

  test('a count of -1 is accepted and ignored', async () => {
    await expectReply(conn, range('LIMIT 0 -1'), bulks('a', 'b'))
    await expectReply(conn, range('LIMIT 5 -1'), bulks('a', 'b'))
    await expectReply(conn, range('REV LIMIT 0 -1'), bulks('b', 'a'))
    await expectReply(
      conn,
      range('WITHSCORES LIMIT 1 -1'),
      bulks('a', '1', 'b', '2'),
    )
    await expectReply(conn, range('LIMIT 0 1 LIMIT 0 -1'), bulks('a', 'b'))
    await expectReply(
      conn,
      ['ZREVRANGE', key, '0', '-1', 'LIMIT', '0', '-1'],
      bulks('b', 'a'),
    )
    await expectReply(
      conn,
      [
        'ZRANGESTORE',
        randomKey('zrange-limit-dest'),
        key,
        '0',
        '-1',
        'LIMIT',
        '0',
        '-1',
      ],
      ':2\r\n',
    )
  })

  test('any other count is refused', async () => {
    await expectReply(conn, range('LIMIT 0 1'), LIMIT_ERROR)
    await expectReply(conn, range('LIMIT 0 -2'), LIMIT_ERROR)
    await expectReply(conn, range('LIMIT 0 -1 LIMIT 0 1'), LIMIT_ERROR)
    await expectReply(
      conn,
      range('LIMIT x -1'),
      '-ERR value is not an integer or out of range\r\n',
    )
  })
})

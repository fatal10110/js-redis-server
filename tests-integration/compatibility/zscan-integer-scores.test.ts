import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * How ZSCAN spells large integral scores of a small sorted set (#707).
 *
 * Redis 7.0+ keeps an integral score within ±2^62 as a listpack integer, and
 * ZSCAN prints that integer. Redis 7.0 still prints every other score reply
 * with `%.17g`, so there ZSCAN and ZSCORE differ. Redis 6.2's ziplist holds
 * the `%.17g` text.
 *
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const isRedis62 = activeProfile === 'redis-6.2'
const percent17g = isRedis62 || activeProfile === 'redis-7.0'

function bulks(...values: string[]): string {
  const items = values.map(v => `$${Buffer.byteLength(v)}\r\n${v}\r\n`)
  return `*${values.length}\r\n${items.join('')}`
}

describe(`ZSCAN integer scores (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  test('spells an integral score of a listpack as an integer', async () => {
    const key = randomKey('zscan-int')
    await expectReply(
      conn,
      [
        'ZADD',
        key,
        ...'-1e17 e 1.5 c 3 i 1e16 g 1e17 a 123456789012345678 b'.split(' '),
        ...'4611686018427387904 m 9.3e18 f inf h'.split(' '),
      ],
      ':9\r\n',
    )
    const integers = isRedis62
      ? ['-1e+17', '1e+17', '1.2345678901234568e+17', '4.6116860184273879e+18']
      : [
          '-100000000000000000',
          '100000000000000000',
          '123456789012345680',
          '4611686018427387904',
        ]
    await expectReply(
      conn,
      ['ZSCAN', key, '0'],
      `*2\r\n$1\r\n0\r\n${bulks(
        ...['e', integers[0]!, 'c', '1.5', 'i', '3'],
        ...['g', '10000000000000000', 'a', integers[1]!, 'b', integers[2]!],
        ...['m', integers[3]!, 'f', '9.3e+18'],
        ...['h', 'inf'],
      )}`,
    )

    const text = percent17g ? '1e+17' : '100000000000000000'
    await expectReply(
      conn,
      ['ZSCORE', key, 'a'],
      `$${text.length}\r\n${text}\r\n`,
    )
  })
})

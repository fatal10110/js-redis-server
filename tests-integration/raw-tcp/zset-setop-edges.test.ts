import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * Sorted-set operations: infinite scores with a zero weight, the order the
 * sources are combined in, and which error comes first (#707).
 *
 * Real zunionInterDiffGenericCommand() checks every source's type before it
 * reads the options, then sorts the sources of a union or an intersection from
 * the smallest to the largest. A union turns every NaN weighted score into 0;
 * an intersection does so for the smallest source only.
 *
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const hasZintercard = activeProfile !== 'redis-6.2'
const percent17g =
  activeProfile === 'redis-6.2' || activeProfile === 'redis-7.0'

const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const SYNTAX = '-ERR syntax error\r\n'

function bulks(...values: string[]): string {
  const items = values.map(v => `$${Buffer.byteLength(v)}\r\n${v}\r\n`)
  return `*${values.length}\r\n${items.join('')}`
}

describe(`Raw TCP sorted-set operation edges (${testRunner.getBackendName()})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function zadd(pairs: string): Promise<string> {
    const args = pairs.split(' ')
    const key = randomKey('zset-setop')
    await expectReply(conn, ['ZADD', key, ...args], `:${args.length / 2}\r\n`)
    return key
  }

  test('ZINTER ignores a NaN from any source but the smallest', async () => {
    const five = await zadd('5 m')
    const inf = await zadd('inf m')
    const rows: [keys: string[], options: string, score: string][] = [
      [[five, inf], 'WEIGHTS 1 0 AGGREGATE MIN', '5'],
      [[five, inf], 'WEIGHTS 1 0 AGGREGATE MAX', '5'],
      [[five, inf], 'WEIGHTS 1 0', '0'],
      [[five, inf], 'WEIGHTS inf 0', '0'],
      [[inf, five], 'WEIGHTS 0 1 AGGREGATE MIN', '0'],
      [[inf, five], 'WEIGHTS 0 1 AGGREGATE MAX', '5'],
      [[inf, inf], 'WEIGHTS 1 0 AGGREGATE MAX', 'inf'],
      [[inf, inf], 'WEIGHTS 0 1 AGGREGATE SUM', 'inf'],
    ]
    const dest = randomKey('zset-setop-dest')
    for (const [keys, options, score] of rows) {
      const tail = ['2', ...keys, ...options.split(' ')]
      await expectReply(
        conn,
        ['ZINTER', ...tail, 'WITHSCORES'],
        bulks('m', score),
      )
      await expectReply(conn, ['ZINTERSTORE', dest, ...tail], ':1\r\n')
      await expectReply(
        conn,
        ['ZRANGE', dest, '0', '-1', 'WITHSCORES'],
        bulks('m', score),
      )
    }

    // A union turns every NaN into 0.
    await expectReply(
      conn,
      [
        'ZUNION',
        '2',
        five,
        inf,
        ...'WEIGHTS 1 0 AGGREGATE MIN WITHSCORES'.split(' '),
      ],
      bulks('m', '0'),
    )
  })

  test('sources are combined from the smallest to the largest', async () => {
    const small = await zadd('inf m')
    const large = await zadd('5 m 1 x 1 y')
    // `small` is read first in both orders, so its NaN is the one reset.
    await expectReply(
      conn,
      [
        'ZINTER',
        '2',
        large,
        small,
        ...'WEIGHTS 1 0 AGGREGATE MIN WITHSCORES'.split(' '),
      ],
      bulks('m', '0'),
    )

    // (inf + -inf → 0) + 5, whatever the argument order.
    const middle = await zadd('-inf m 1 x')
    await expectReply(
      conn,
      ['ZINTER', '3', large, middle, small, 'WITHSCORES'],
      bulks('m', '5'),
    )
    await expectReply(
      conn,
      ['ZUNION', '3', large, middle, small, 'WITHSCORES'],
      bulks('y', '1', 'x', '2', 'm', '5'),
    )

    // (0.1 + 0.2) + 0.3, not (0.3 + 0.2) + 0.1.
    const tenth = await zadd('0.1 m')
    const fifth = await zadd('0.2 m 1 x')
    const third = await zadd('0.3 m 1 x 1 y')
    const sum = percent17g ? '0.60000000000000009' : '0.6000000000000001'
    for (const command of ['ZINTER', 'ZUNION']) {
      const extra = command === 'ZUNION' ? ['y', '1', 'x', '2'] : []
      await expectReply(
        conn,
        [command, '3', third, fifth, tenth, 'WITHSCORES'],
        bulks('m', sum, ...extra),
      )
    }
  })

  test('a source of the wrong type comes before a bad option', async () => {
    const str = randomKey('zset-setop-str')
    const dest = randomKey('zset-setop-dest')
    const zset = await zadd('1 a 2 b')
    await expectReply(conn, ['SET', str, 'v'], '+OK\r\n')

    const wrongType = [
      ['ZUNION', '1', str, 'BAD'],
      ['ZINTER', '1', str, 'WEIGHTS', 'x'],
      ['ZDIFF', '1', str, 'BAD'],
      ['ZUNIONSTORE', dest, '1', str, 'BAD'],
      ['ZINTERSTORE', dest, '1', str, 'AGGREGATE', 'bad'],
      ['ZDIFFSTORE', dest, '1', str, 'BAD'],
      ['ZUNION', '2', str, zset, 'WEIGHTS', '1'],
      ['ZUNION', '2', zset, str, 'WEIGHTS', '1'],
      ...(hasZintercard
        ? [
            ['ZINTERCARD', '1', str, 'BAD'],
            ['ZINTERCARD', '1', str, 'LIMIT', '-1'],
          ]
        : []),
    ]
    for (const args of wrongType) await expectReply(conn, args, WRONGTYPE)

    await expectReply(conn, ['ZUNION', '1', zset, 'BAD'], SYNTAX)
    await expectReply(
      conn,
      ['ZUNION', '1', randomKey('zset-setop-none'), 'BAD'],
      SYNTAX,
    )
    await expectReply(conn, ['ZUNION', '3', str, zset], SYNTAX)

    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, ['ZUNION', '1', str, 'BAD'], '+QUEUED\r\n')
    await expectReply(conn, ['ZUNION', '1', zset, 'BAD'], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*2\r\n${WRONGTYPE}${SYNTAX}`)
  })

  test('WEIGHTS with too few arguments after it is a syntax error', async () => {
    const a = await zadd('1 m')
    const b = await zadd('2 m')
    const dest = randomKey('zset-setop-dest')
    const notFloat = '-ERR weight value is not a float\r\n'
    const rows: [args: string[], reply: string][] = [
      [['ZUNION', '2', a, b, 'WEIGHTS'], SYNTAX],
      [['ZUNION', '2', a, b, 'WEIGHTS', 'x'], SYNTAX],
      [['ZINTER', '2', a, b, 'WEIGHTS', 'WITHSCORES'], SYNTAX],
      [['ZUNIONSTORE', dest, '2', a, b, 'WEIGHTS', 'AGGREGATE'], SYNTAX],
      [['ZINTERSTORE', dest, '2', a, b, 'WEIGHTS', 'x'], SYNTAX],
      // Enough arguments: they are read as weights, whatever they spell.
      [['ZUNION', '2', a, b, 'WEIGHTS', '1', 'WITHSCORES'], notFloat],
      [['ZUNIONSTORE', dest, '2', a, b, 'WEIGHTS', '1', 'x'], notFloat],
    ]
    for (const [args, reply] of rows) await expectReply(conn, args, reply)
  })
})

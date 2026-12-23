import { after, before, beforeEach, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * Lex ranges over a listpack sorted set with different scores (#790). Rank
 * order is not lex order there, and real servers do not test every member:
 * they look for one end of the range, then walk the rank order until a member
 * is past the other bound (zzlFirstInLexRange(), zzlLastInLexRange() and
 * genericZrangebylexCommand(), redis@7.2.4 t_zset.c:931-1005, 3483-3545).
 *
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0. A skiplist descends through random levels, so
 * its answer for such a set changes from run to run: none is asserted here.
 */
const testRunner = new TestRunner()

function bulks(...values: string[]): string {
  const items = values.map(v => `$${Buffer.byteLength(v)}\r\n${v}\r\n`)
  return `*${values.length}\r\n${items.join('')}`
}

const EMPTY = '*0\r\n'

describe(`Raw TCP lex ranges over mixed scores (${testRunner.getBackendName()})`, () => {
  let conn: RawRedisConnection
  let key: string
  let zigzag: string
  let dest: string

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  beforeEach(async () => {
    key = randomKey('lex-mixed')
    zigzag = randomKey('lex-zigzag')
    dest = randomKey('lex-dest')
    await zadd(key, 'm1', 'B', 'a', 'q')
    await zadd(zigzag, 'a', 'z', 'b', 'y', 'c')
  })

  /** Adds the members with scores 1, 2, 3, ..., so they rank as listed. */
  async function zadd(name: string, ...members: string[]): Promise<void> {
    const pairs = members.flatMap((member, i) => [String(i + 1), member])
    await expectReply(conn, ['ZADD', name, ...pairs], `:${members.length}\r\n`)
  }

  /** Runs `command` on the key `name`, with `args` split on spaces. */
  async function expectOn(
    name: string,
    command: string,
    args: string,
    expected: string,
  ): Promise<void> {
    await expectReply(conn, [command, name, ...args.split(' ')], expected)
  }

  test('a forward range walks from the first member that reaches min', async () => {
    const all = bulks('m1', 'B', 'a', 'q')
    await expectOn(key, 'ZRANGEBYLEX', '[a (z', all)
    await expectOn(key, 'ZRANGE', '[a (z BYLEX', all)
    await expectOn(key, 'ZRANGEBYLEX', '[b +', all)
    await expectOn(key, 'ZRANGEBYLEX', '- +', all)
    await expectOn(zigzag, 'ZRANGEBYLEX', '- [d', bulks('a'))
    await expectOn(zigzag, 'ZRANGEBYLEX', '(a +', bulks('z', 'b', 'y', 'c'))
  })

  test('a reverse range walks back from the last member within max', async () => {
    await expectOn(key, 'ZREVRANGEBYLEX', '(z [a', bulks('q', 'a'))
    await expectOn(key, 'ZRANGE', '(z [a BYLEX REV', bulks('q', 'a'))
    await expectOn(key, 'ZREVRANGEBYLEX', '+ [b', bulks('q'))
    await expectOn(
      zigzag,
      'ZREVRANGEBYLEX',
      '[d -',
      bulks('c', 'y', 'b', 'z', 'a'),
    )
  })

  test('the range is empty when its search ends outside the bounds', async () => {
    // The first member is past max.
    await expectOn(key, 'ZRANGEBYLEX', '- [b', EMPTY)
    await expectOn(key, 'ZREVRANGEBYLEX', '[b -', EMPTY)
    // The last member is below min.
    await expectOn(key, 'ZRANGEBYLEX', '[r +', EMPTY)
    await expectOn(zigzag, 'ZRANGEBYLEX', '[d +', EMPTY)
    await expectOn(zigzag, 'ZREVRANGEBYLEX', '+ [d', EMPTY)
    // The first member that reaches min is z, past max.
    await expectOn(zigzag, 'ZRANGEBYLEX', '[b [d', EMPTY)
    await expectOn(zigzag, 'ZLEXCOUNT', '[b [d', ':0\r\n')
    // Bounds no member can meet.
    await expectOn(key, 'ZRANGEBYLEX', '[z [a', EMPTY)
    await expectOn(key, 'ZRANGEBYLEX', '(a (a', EMPTY)
    await expectOn(key, 'ZRANGEBYLEX', '+ -', EMPTY)
  })

  test('LIMIT skips its offset without testing the bounds', async () => {
    await expectOn(key, 'ZRANGEBYLEX', '[a (z LIMIT 1 2', bulks('B', 'a'))
    await expectOn(key, 'ZREVRANGEBYLEX', '(z [a LIMIT 1 2', bulks('a'))
    // The walk stops at z, unless the offset has already skipped it.
    await expectOn(zigzag, 'ZRANGEBYLEX', '- [d LIMIT 0 -1', bulks('a'))
    await expectOn(zigzag, 'ZRANGEBYLEX', '- [d LIMIT 1 2', EMPTY)
    await expectOn(zigzag, 'ZRANGEBYLEX', '- [d LIMIT 2 5', bulks('b'))
    await expectOn(zigzag, 'ZRANGE', '- [d BYLEX LIMIT 4 -1', bulks('c'))
    await expectOn(zigzag, 'ZRANGEBYLEX', '- [d LIMIT 5 1', EMPTY)
    await expectOn(zigzag, 'ZRANGEBYLEX', '- [d LIMIT 2 0', EMPTY)
    await expectOn(zigzag, 'ZRANGEBYLEX', '- [d LIMIT -1 2', EMPTY)
    // The reverse walk (y b z) stops at b in the same way.
    await zadd(dest, 'z', 'b', 'y')
    await expectOn(dest, 'ZREVRANGEBYLEX', '+ [d', bulks('y'))
    await expectOn(dest, 'ZREVRANGEBYLEX', '+ [d LIMIT 1 1', EMPTY)
    await expectOn(dest, 'ZREVRANGEBYLEX', '+ [d LIMIT 2 1', bulks('z'))
  })

  test('ZLEXCOUNT counts the same walk', async () => {
    await expectOn(key, 'ZLEXCOUNT', '[a (z', ':4\r\n')
    await expectOn(key, 'ZLEXCOUNT', '- [b', ':0\r\n')
    await expectOn(zigzag, 'ZLEXCOUNT', '- [d', ':1\r\n')
    await expectOn(zigzag, 'ZLEXCOUNT', '(a +', ':4\r\n')
  })

  test('ZRANGESTORE BYLEX stores the same walk', async () => {
    const store = (args: string) => [
      'ZRANGESTORE',
      dest,
      key,
      ...args.split(' '),
    ]
    await expectReply(conn, store('[a (z BYLEX'), ':4\r\n')
    await expectOn(
      dest,
      'ZRANGE',
      '0 -1 WITHSCORES',
      bulks('m1', '1', 'B', '2', 'a', '3', 'q', '4'),
    )
    await expectReply(conn, store('(z [a BYLEX REV'), ':2\r\n')
    await expectOn(dest, 'ZRANGE', '0 -1 WITHSCORES', bulks('a', '3', 'q', '4'))
    await expectReply(conn, store('- [b BYLEX'), ':0\r\n')
    await expectReply(conn, ['EXISTS', dest], ':0\r\n')
  })

  test('ZREMRANGEBYLEX removes the same walk', async () => {
    await expectOn(zigzag, 'ZREMRANGEBYLEX', '- [d', ':1\r\n')
    await expectOn(zigzag, 'ZRANGE', '0 -1', bulks('z', 'b', 'y', 'c'))
    await expectOn(zigzag, 'ZREMRANGEBYLEX', '- [d', ':0\r\n')
    await expectOn(key, 'ZREMRANGEBYLEX', '[a (z', ':4\r\n')
    await expectReply(conn, ['EXISTS', key], ':0\r\n')
  })
})

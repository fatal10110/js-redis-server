import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply, send } from './helpers'

/**
 * Sorted sets, streams and set intersections answer from an ordered index or
 * stop early (#690): the bytes must stay those of a full sort or walk, with
 * writes in between too.
 */
const testRunner = new TestRunner()

const bulk = (text: string) => `$${Buffer.byteLength(text)}\r\n${text}\r\n`
const list = (...items: string[]) => `*${items.length}\r\n${items.join('')}`
const bulks = (...items: string[]) => list(...items.map(bulk))
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'

describe(`Ordered reads (${testRunner.getBackendName()})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  test('ranks and ranges follow every write to a sorted set', async () => {
    const key = randomKey()
    const steps: [command: string, reply: string][] = [
      ['ZADD KEY 1 b 1 a 2 c 1 é', ':4\r\n'],
      ['ZRANK KEY a', ':0\r\n'],
      ['ZRANK KEY é', ':2\r\n'],
      ['ZREVRANK KEY a', ':3\r\n'],
      ['ZRANK KEY none', '$-1\r\n'],
      // Move a member up, then add one that ties with it.
      ['ZADD KEY 2 a 2 B', ':1\r\n'],
      ['ZRANGE KEY 0 -1', bulks('b', 'é', 'B', 'a', 'c')],
      ['ZRANGE KEY -2 -1 REV', bulks('é', 'b')],
      ['ZREVRANGE KEY 0 1 WITHSCORES', bulks('c', '2', 'a', '2')],
      ['ZRANGE KEY 3 1', '*0\r\n'],
      ['ZRANGE KEY 4 100', bulks('c')],
      ['ZREVRANGE KEY 5 9', '*0\r\n'],
      ['ZINCRBY KEY -1.5 c', bulk('0.5')],
      ['ZRANK KEY c', ':0\r\n'],
      ['ZREM KEY é', ':1\r\n'],
      ['ZRANGEBYSCORE KEY (0.5 2 LIMIT 1 2', bulks('B', 'a')],
      ['ZREVRANGEBYSCORE KEY 2 (0.5 LIMIT 0 2', bulks('a', 'B')],
      ['ZRANGEBYSCORE KEY 2 1', '*0\r\n'],
      ['ZRANGE KEY (1 +inf BYSCORE', bulks('B', 'a')],
      ['ZPOPMAX KEY', bulks('a', '2')],
      ['ZPOPMIN KEY 2', bulks('c', '0.5', 'b', '1')],
      ['ZPOPMAX KEY 0', '*0\r\n'],
      ['ZRANGE KEY 0 -1 WITHSCORES', bulks('B', '2')],
      ['ZREMRANGEBYRANK KEY 0 0', ':1\r\n'],
      ['ZPOPMIN KEY', '*0\r\n'],
    ]
    for (const [command, reply] of steps) {
      await expectReply(conn, command.replace('KEY', key).split(' '), reply)
    }
  })

  test('a queued range is not changed by a pop or a new score after it', async () => {
    const key = randomKey()
    await send(conn, ['ZADD', key, '1', 'a', '2', 'b', '3', 'c'])
    await expectReply(conn, ['ZRANK', key, 'c'], ':2\r\n')
    const queued: [args: string[], reply: string][] = [
      [['ZRANGE', key, '0', '-1'], bulks('a', 'b', 'c')],
      [['ZREVRANGE', key, '0', '-1'], bulks('c', 'b', 'a')],
      [['ZADD', key, '9', 'a'], ':0\r\n'],
      [
        ['ZRANGE', key, '0', '-1', 'WITHSCORES'],
        bulks('b', '2', 'c', '3', 'a', '9'),
      ],
      [['ZPOPMIN', key], bulks('b', '2')],
      [['ZRANGE', key, '0', '-1'], bulks('c', 'a')],
    ]
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    for (const [args] of queued) await expectReply(conn, args, '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], list(...queued.map(([, reply]) => reply)))
  })

  test('a stream range starts and stops at its ids', async () => {
    const key = randomKey()
    const entry = (id: string) => list(bulk(id), bulks('f', id))
    const entries = (...ids: string[]) => list(...ids.map(entry))
    for (const id of ['1-1', '1-2', '2-1', '4-0']) {
      await expectReply(conn, ['XADD', key, id, 'f', id], bulk(id))
    }
    const ranges: [command: string, reply: string][] = [
      ['XRANGE KEY - + COUNT 1', entries('1-1')],
      ['XREVRANGE KEY + - COUNT 1', entries('4-0')],
      ['XRANGE KEY (1-1 (4-0', entries('1-2', '2-1')],
      ['XREVRANGE KEY 1 1 COUNT 5', entries('1-2', '1-1')],
      ['XRANGE KEY 3 3', '*0\r\n'],
      ['XRANGE KEY 2 1', '*0\r\n'],
      ['XREVRANGE KEY 1 2 COUNT 1', '*0\r\n'],
      ['XRANGE KEY - + COUNT 0', '*-1\r\n'],
      ['XDEL KEY 1-2 3-0', ':1\r\n'],
      ['XRANGE KEY 1-2 +', entries('2-1', '4-0')],
      ['XREAD COUNT 1 STREAMS KEY 1-2', list(list(bulk(key), entries('2-1')))],
      ['XREAD STREAMS KEY 4-0', '*-1\r\n'],
    ]
    for (const [command, reply] of ranges) {
      await expectReply(conn, command.replace('KEY', key).split(' '), reply)
    }
  })

  test('SINTERCARD checks every key before it stops at its LIMIT', async t => {
    if (activeProfile === 'redis-6.2') {
      t.skip('SINTERCARD is Redis 7.0+')
      return
    }
    const tag = randomKey()
    const [one, two, string, none] = ['1', '2', 's', 'n'].map(
      name => `{${tag}}:${name}`,
    )
    await send(conn, ['SADD', one, 'x', 'y', 'z'])
    await send(conn, ['SADD', two, 'w', 'x', 'y', 'z'])
    await send(conn, ['SET', string, 'v'])
    const cases: [args: string[], reply: string][] = [
      [[one, two], ':3\r\n'],
      [[one, two, 'LIMIT', '1'], ':1\r\n'],
      [[two, one, 'LIMIT', '2'], ':2\r\n'],
      [[one, two, 'LIMIT', '0'], ':3\r\n'],
      [[one, two, 'LIMIT', '9'], ':3\r\n'],
      [[one, one], ':3\r\n'],
      [[one, none, 'LIMIT', '1'], ':0\r\n'],
      [[none, string], WRONGTYPE],
      [[one, string, 'LIMIT', '1'], WRONGTYPE],
      [[one, two, 'LIMIT', '-1'], "-ERR LIMIT can't be negative\r\n"],
    ]
    for (const [args, reply] of cases) {
      await expectReply(conn, ['SINTERCARD', '2', ...args], reply)
    }
  })

  test('a single random element is one of the collection', async () => {
    const [set, hash, zset, none] = ['s', 'h', 'z', 'n'].map(
      name => `${name}:${randomKey()}`,
    )
    await send(conn, ['SADD', set, 'a', 'b', 'c'])
    await send(conn, ['HSET', hash, 'a', '1', 'b', '2', 'c', '3'])
    await send(conn, ['ZADD', zset, '1', 'a', '2', 'b', '3', 'c'])
    for (const [command, key] of [
      ['SRANDMEMBER', set],
      ['HRANDFIELD', hash],
      ['ZRANDMEMBER', zset],
    ]) {
      const seen = new Set<string>()
      for (let i = 0; i < 200; i++) {
        conn.write(commandFrame(command, key))
        seen.add((await conn.readRawFrame()).toString())
      }
      assert.deepStrictEqual(
        Array.from(seen).sort(),
        ['a', 'b', 'c'].map(bulk),
        command,
      )
      await expectReply(conn, [command, none], '$-1\r\n')
    }
  })
})

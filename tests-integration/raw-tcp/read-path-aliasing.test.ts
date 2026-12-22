import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply, send } from './helpers'

/**
 * A reply shows the value as it was when its command ran, whatever later
 * commands do to the key before the reply is sent: at EXEC for a queued
 * command, at the end of the script for `redis.call` (#690).
 */
const testRunner = new TestRunner()

const bulk = (text: string) => `$${Buffer.byteLength(text)}\r\n${text}\r\n`

describe(`Replies and later writes (${testRunner.getBackendName()})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  async function expectExec(
    commands: [args: string[], reply: string][],
  ): Promise<void> {
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    for (const [args] of commands) await expectReply(conn, args, '+QUEUED\r\n')
    const replies = commands.map(([, reply]) => reply)
    await expectReply(
      conn,
      ['EXEC'],
      `*${replies.length}\r\n${replies.join('')}`,
    )
  }

  test('a queued GET is not changed by the string writers after it', async () => {
    const key = randomKey()
    await send(conn, ['SET', key, 'abcd'])
    await expectExec([
      [['GET', key], bulk('abcd')],
      [['SETRANGE', key, '0', 'z'], ':4\r\n'],
      [['GET', key], bulk('zbcd')],
      [['SETBIT', key, '7', '1'], ':0\r\n'],
      [['GETRANGE', key, '0', '1'], bulk('{b')],
      [['BITFIELD', key, 'SET', 'u8', '8', '99'], '*1\r\n:98\r\n'],
      [['GET', key], bulk('{ccd')],
    ])
  })

  test('a queued read of a collection is not changed by later writes', async () => {
    const [list, hash, set, zset] = ['l', 'h', 's', 'z'].map(
      name => `${name}:${randomKey()}`,
    )
    await send(conn, ['RPUSH', list, 'a'])
    await send(conn, ['HSET', hash, 'f', 'v'])
    await send(conn, ['SADD', set, 'm'])
    await send(conn, ['ZADD', zset, '1', 'm'])
    await expectExec([
      [['LRANGE', list, '0', '-1'], `*1\r\n${bulk('a')}`],
      [['LSET', list, '0', 'b'], '+OK\r\n'],
      [['LINDEX', list, '0'], bulk('b')],
      [['HGETALL', hash], `*2\r\n${bulk('f')}${bulk('v')}`],
      [['HSET', hash, 'f', 'w'], ':0\r\n'],
      [['HGET', hash, 'f'], bulk('w')],
      [['SMEMBERS', set], `*1\r\n${bulk('m')}`],
      [['SREM', set, 'm'], ':1\r\n'],
      [
        ['ZRANGE', zset, '0', '-1', 'WITHSCORES'],
        `*2\r\n${bulk('m')}${bulk('1')}`,
      ],
      [['ZADD', zset, '2', 'm'], ':0\r\n'],
      [['ZSCORE', zset, 'm'], bulk('2')],
    ])
  })

  test('a script keeps the value it read', async () => {
    const key = randomKey()
    await send(conn, ['SET', key, 'abc'])
    const script =
      "local v = redis.call('get', KEYS[1]) " +
      "redis.call('setrange', KEYS[1], 0, 'x') " +
      "return {v, redis.call('get', KEYS[1])}"
    await expectReply(
      conn,
      ['EVAL', script, '1', key],
      `*2\r\n${bulk('abc')}${bulk('xbc')}`,
    )
  })

  test('a copied or renamed key does not follow its source', async () => {
    const tag = randomKey()
    const [source, copy] = [`{${tag}}:source`, `{${tag}}:copy`]
    await send(conn, ['RPUSH', source, 'a'])
    await expectReply(conn, ['COPY', source, copy], ':1\r\n')
    await expectReply(conn, ['RPUSH', source, 'b'], ':2\r\n')
    await expectReply(conn, ['LRANGE', copy, '0', '-1'], `*1\r\n${bulk('a')}`)
    await expectReply(conn, ['RENAME', source, copy], '+OK\r\n')
    await expectReply(conn, ['RPUSH', source, 'c'], ':1\r\n')
    await expectReply(
      conn,
      ['LRANGE', copy, '0', '-1'],
      `*2\r\n${bulk('a')}${bulk('b')}`,
    )
  })
})

import assert from 'node:assert'
import { createConnection } from 'node:net'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * The order of HRANDFIELD / ZRANDMEMBER replies with a count, and replies of
 * millions of picks (#706). Checked against redis-server 6.2.14, 7.0.15,
 * 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 *
 * - A count that covers the collection replies all of it in the order the
 *   server iterates it: a small hash in insertion order, a sorted set from the
 *   highest rank down.
 * - From 7.2 a smaller count samples a listpack in storage order (a sorted set
 *   from the lowest rank up). 6.2 / 7.0 reply such a sample in random order.
 * - A negative count has no upper limit: there is no error for it.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const orderedSamples = profile !== 'redis-6.2' && profile !== 'redis-7.0'

const MAX = '9223372036854775807'

const bulk = (value: string) => `$${Buffer.byteLength(value)}\r\n${value}\r\n`
const list = (...values: string[]) =>
  `*${values.length}\r\n${values.map(bulk).join('')}`

describe(`random sampling (${testRunner.getBackendName()}, ${profile})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    for (const connection of connections) connection.close()
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(resp: 2 | 3 = 2): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    if (resp === 3) await send(connection, ['HELLO', '3'])
    return connection
  }

  /** `command` replies `expected` directly, from EXEC and from a script. */
  async function expectEverywhere(
    conn: RawRedisConnection,
    command: string[],
    expected: string,
  ): Promise<void> {
    await expectReply(conn, command, expected)

    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, command, '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*1\r\n${expected}`)

    const [name, key, ...rest] = command
    const script = 'return redis.call(ARGV[1], KEYS[1], unpack(ARGV, 2))'
    await expectReply(conn, ['EVAL', script, '1', key, name, ...rest], expected)
  }

  /** The bulk strings of an array reply, in reply order. */
  async function membersOf(
    conn: RawRedisConnection,
    command: string[],
  ): Promise<string[]> {
    conn.write(commandFrame(...command))
    const reply = await conn.readFrame()
    assert.ok(Array.isArray(reply), String(reply))
    return reply.map(String)
  }

  /**
   * How the reply to `command` starts, and its size. Counted off a socket of
   * its own: RawRedisConnection parses a frame again for every chunk.
   */
  function measureReply(
    command: string[],
  ): Promise<{ head: string; size: number }> {
    const pong = '+PONG\r\n'
    return new Promise((resolve, reject) => {
      const socket = createConnection({ host: '127.0.0.1', port })
      let head = ''
      let tail = ''
      let size = 0
      socket.on('error', reject)
      socket.on('data', chunk => {
        size += chunk.length
        if (head.length < 32) head += chunk.toString('latin1', 0, 32)
        tail = (tail + chunk.toString('latin1', chunk.length - 32)).slice(-32)
        if (tail.endsWith(pong)) {
          socket.end()
          resolve({ head, size: size - pong.length })
        }
      })
      socket.write(
        Buffer.concat([commandFrame(...command), commandFrame('PING')]),
      )
    })
  }

  test('HRANDFIELD replies a covered hash in insertion order', async () => {
    const conn = await connect()
    const key = randomKey()
    const pairs = ['a', '1', 'b', '2', 'c', '3', 'd', '4', 'e', '5']
    await send(conn, ['HSET', key, ...pairs])

    for (const count of ['5', '99', MAX]) {
      await expectEverywhere(
        conn,
        ['HRANDFIELD', key, count],
        list('a', 'b', 'c', 'd', 'e'),
      )
    }
    for (const count of ['5', '99']) {
      await expectEverywhere(
        conn,
        ['HRANDFIELD', key, count, 'WITHVALUES'],
        list(...pairs),
      )
    }

    // An updated field keeps its place; a deleted one comes back at the end.
    await send(conn, ['HSET', key, 'a', '9'])
    await send(conn, ['HDEL', key, 'b'])
    await send(conn, ['HSET', key, 'b', '2'])
    await expectReply(
      conn,
      ['HRANDFIELD', key, '9', 'WITHVALUES'],
      list('a', '9', 'c', '3', 'd', '4', 'e', '5', 'b', '2'),
    )
  })

  test('ZRANDMEMBER replies a covered sorted set from the highest rank down', async () => {
    const conn = await connect()
    const key = randomKey()
    const ties = randomKey()
    const skiplist = randomKey()
    const long = 'x'.repeat(70)
    const added = ['5', 'e', '1', 'a', '3', 'c', '2', 'b', '4', 'd']
    await send(conn, ['ZADD', key, ...added])
    await send(conn, ['ZADD', ties, '1', 'c', '1', 'a', '1', 'b'])
    await send(conn, ['ZADD', skiplist, '2', long, '3', 'c', '1', 'a'])

    for (const count of ['5', '99', MAX]) {
      await expectEverywhere(
        conn,
        ['ZRANDMEMBER', key, count],
        list('e', 'd', 'c', 'b', 'a'),
      )
    }
    for (const count of ['5', '99']) {
      await expectEverywhere(
        conn,
        ['ZRANDMEMBER', key, count, 'WITHSCORES'],
        list('e', '5', 'd', '4', 'c', '3', 'b', '2', 'a', '1'),
      )
    }
    await expectReply(conn, ['ZRANDMEMBER', ties, '3'], list('c', 'b', 'a'))
    await expectReply(
      conn,
      ['ZRANDMEMBER', skiplist, '3'],
      list('c', long, 'a'),
    )
  })

  test('RESP3 nests the pairs, repeated ones too', async () => {
    const conn = await connect(3)
    const hash = randomKey()
    const zset = randomKey()
    const oneField = randomKey()
    const oneMember = randomKey()
    await send(conn, ['HSET', hash, 'b', '1', 'a', '2'])
    await send(conn, ['ZADD', zset, '1', 'a', '2', 'b'])
    await send(conn, ['HSET', oneField, 'f', 'v'])
    await send(conn, ['ZADD', oneMember, '1.5', 'm'])

    await expectReply(
      conn,
      ['HRANDFIELD', hash, '2', 'WITHVALUES'],
      `*2\r\n${list('b', '1')}${list('a', '2')}`,
    )
    await expectReply(
      conn,
      ['ZRANDMEMBER', zset, '2', 'WITHSCORES'],
      `*2\r\n*2\r\n${bulk('b')},2\r\n*2\r\n${bulk('a')},1\r\n`,
    )
    await expectReply(
      conn,
      ['HRANDFIELD', oneField, '-3', 'WITHVALUES'],
      `*3\r\n${list('f', 'v').repeat(3)}`,
    )
    await expectReply(
      conn,
      ['ZRANDMEMBER', oneMember, '-2', 'WITHSCORES'],
      `*2\r\n${`*2\r\n${bulk('m')},1.5\r\n`.repeat(2)}`,
    )
  })

  test('a negative count repeats members', async () => {
    const conn = await connect()
    const set = randomKey()
    const hash = randomKey()
    const zset = randomKey()
    await send(conn, ['SADD', set, 'm'])
    await send(conn, ['HSET', hash, 'f', 'v'])
    await send(conn, ['ZADD', zset, '1.5', 'm'])

    await expectEverywhere(
      conn,
      ['SRANDMEMBER', set, '-3'],
      list('m', 'm', 'm'),
    )
    await expectEverywhere(conn, ['HRANDFIELD', hash, '-2'], list('f', 'f'))
    await expectEverywhere(
      conn,
      ['HRANDFIELD', hash, '-2', 'WITHVALUES'],
      list('f', 'v', 'f', 'v'),
    )
    await expectEverywhere(
      conn,
      ['ZRANDMEMBER', zset, '-2', 'WITHSCORES'],
      list('m', '1.5', 'm', '1.5'),
    )
  })

  test('a smaller count samples distinct members, in storage order from 7.2', async () => {
    const conn = await connect()
    const hash = randomKey()
    const zset = randomKey()
    const stored = ['e', 'b', 'd', 'a', 'c']
    const pairs = stored.flatMap(field => [field, 'v'])
    const ranked = stored.flatMap((member, rank) => [String(rank), member])
    await send(conn, ['HSET', hash, ...pairs])
    await send(conn, ['ZADD', zset, ...ranked])

    for (let round = 0; round < 20; round++) {
      for (const [command, key] of [
        ['HRANDFIELD', hash],
        ['ZRANDMEMBER', zset],
      ]) {
        for (const count of [1, 2, 4]) {
          const sample = await membersOf(conn, [command, key, String(count)])
          const inOrder = stored.filter(member => sample.includes(member))
          assert.strictEqual(sample.length, count, String(sample))
          assert.strictEqual(inOrder.length, count, String(sample))
          if (orderedSamples) assert.deepStrictEqual(sample, inOrder)
        }
      }
    }
  })

  test('a negative count of millions is answered in full', async () => {
    const conn = await connect()
    const set = randomKey()
    const hash = randomKey()
    const zset = randomKey()
    await send(conn, ['SADD', set, 'a', 'b'])
    await send(conn, ['HSET', hash, 'a', '1', 'b', '2'])
    await send(conn, ['ZADD', zset, '1', 'a', '2', 'b'])

    const picks = 3_000_000
    const count = String(-picks)
    const cases: [string[], number][] = [
      [['SRANDMEMBER', set, count], picks],
      [['HRANDFIELD', hash, count], picks],
      [['HRANDFIELD', hash, count, 'WITHVALUES'], picks * 2],
      [['ZRANDMEMBER', zset, count], picks],
      [['ZRANDMEMBER', zset, count, 'WITHSCORES'], picks * 2],
    ]
    for (const [command, elements] of cases) {
      const { head, size } = await measureReply(command)
      const header = `*${elements}\r\n`
      assert.ok(head.startsWith(`${header}$1\r\n`), `${command}: ${head}`)
      assert.strictEqual(size, header.length + elements * bulk('a').length)
    }
  })
})

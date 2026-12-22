import assert from 'node:assert/strict'
import { after, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { expectReply, send } from '../raw-tcp/helpers'
import { RawRedisConnection, respText } from '../raw-tcp/raw-connection'

/**
 * How blocked clients are served once a write, a transaction or a script made
 * several keys ready, and how long a huge timeout blocks (#708).
 *
 * Ready keys are served in the order they became ready, each to its clients in
 * the order they blocked. Before 7.2 a client gets the ready key's element;
 * from 7.2 its command is re-executed, so its own key order decides. Checked
 * against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server
 * 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const hasMultiPop = activeProfile !== 'redis-6.2'
const reexecutes = hasMultiPop && activeProfile !== 'redis-7.0'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const OUT_OF_RANGE = '-ERR timeout is out of range\r\n'

type Reply = string | Reply[]

/** RESP2 bulk strings and arrays of them. */
function resp(reply: Reply): string {
  if (typeof reply === 'string') {
    return `$${Buffer.byteLength(reply)}\r\n${reply}\r\n`
  }
  return `*${reply.length}\r\n${reply.map(resp).join('')}`
}

describe(`Blocked clients and ready keys (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let writer: RawRedisConnection
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
    writer = await connect()
  })

  after(async () => {
    for (const connection of connections) connection.close()
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  /** Send a blocking command and wait until the server lists it as blocked. */
  async function block(...args: string[]): Promise<RawRedisConnection> {
    const conn = await connect()
    conn.write(commandFrame('CLIENT', 'ID'))
    const id = (await conn.readRawFrame()).toString().slice(1, -2)
    conn.write(commandFrame(...args))

    const deadline = Date.now() + 5000
    for (;;) {
      writer.write(commandFrame('CLIENT', 'LIST'))
      const line = respText(await writer.readFrame())
        .split('\n')
        .find(entry => entry.startsWith(`id=${id} `))
      if (line && / flags=\w*b/.test(line)) return conn
      assert.ok(Date.now() < deadline, `${args.join(' ')} never blocked`)
      await delay(10)
    }
  }

  async function transaction(...commands: string[][]): Promise<void> {
    await send(writer, ['MULTI'])
    for (const command of commands) await send(writer, command)
    await send(writer, ['EXEC'])
  }

  async function expectNext(
    conn: RawRedisConnection,
    expected: string,
  ): Promise<void> {
    assert.strictEqual((await conn.readRawFrame()).toString(), expected)
  }

  /** Nothing was sent to `conn` yet: the next push is what it is served. */
  async function expectStillBlocked(
    conn: RawRedisConnection,
    key: string,
  ): Promise<void> {
    await send(writer, ['RPUSH', key, 'later'])
    await expectNext(conn, resp([key, 'later']))
  }

  function twoKeys(): [string, string] {
    const id = randomKey()
    return [`ready:1:${id}`, `ready:2:${id}`]
  }

  test('a list waiter is served the first ready key before 7.2, its own first key after', async () => {
    const [k1, k2] = twoKeys()
    const waiter = await block('BLPOP', k1, k2, '0')
    await transaction(['RPUSH', k2, 'b'], ['RPUSH', k1, 'a'])
    await expectNext(waiter, resp(reexecutes ? [k1, 'a'] : [k2, 'b']))
  })

  test('the same from a script', async () => {
    const [k1, k2] = twoKeys()
    const waiter = await block('BRPOP', k1, k2, '0')
    await send(writer, [
      'EVAL',
      "redis.call('rpush', KEYS[2], 'b') redis.call('rpush', KEYS[1], 'a')",
      '2',
      k1,
      k2,
    ])
    await expectNext(waiter, resp(reexecutes ? [k1, 'a'] : [k2, 'b']))
  })

  test('a sorted set waiter follows the same rule', async () => {
    const [k1, k2] = twoKeys()
    const waiter = await block('BZPOPMIN', k1, k2, '0')
    await transaction(['ZADD', k2, '1', 'b'], ['ZADD', k1, '1', 'a'])
    await expectNext(waiter, resp(reexecutes ? [k1, 'a', '1'] : [k2, 'b', '1']))
  })

  test('BLMPOP and BZMPOP follow the same rule', async t => {
    if (!hasMultiPop) return t.skip('no BLMPOP / BZMPOP before 7.0')
    const [l1, l2] = twoKeys()
    const list = await block('BLMPOP', '0', '2', l1, l2, 'LEFT')
    await transaction(['RPUSH', l2, 'b'], ['RPUSH', l1, 'a'])
    await expectNext(list, resp(reexecutes ? [l1, ['a']] : [l2, ['b']]))

    const [z1, z2] = twoKeys()
    const zset = await block('BZMPOP', '0', '2', z1, z2, 'MIN')
    await transaction(['ZADD', z2, '1', 'b'], ['ZADD', z1, '1', 'a'])
    await expectNext(
      zset,
      resp(reexecutes ? [z1, [['a', '1']]] : [z2, [['b', '1']]]),
    )
  })

  test('a key keeps its place while the transaction deletes and refills it', async () => {
    const [k1, k2] = twoKeys()
    const waiter = await block('BLPOP', k1, k2, '0')
    await transaction(
      ['RPUSH', k2, 'b'],
      ['DEL', k2],
      ['RPUSH', k1, 'a'],
      ['RPUSH', k2, 'c'],
    )
    await expectNext(waiter, resp(reexecutes ? [k1, 'a'] : [k2, 'c']))
  })

  test('another key of the wrong type only matters to a re-executed command', async () => {
    const [k1, k2] = twoKeys()
    const waiter = await block('BLPOP', k1, k2, '0')
    await transaction(['RPUSH', k2, 'b'], ['SET', k1, 'x'])
    await expectNext(waiter, reexecutes ? WRONGTYPE : resp([k2, 'b']))
  })

  test('a ready key that changed type before it is served is passed over', async () => {
    const [k1, k2] = twoKeys()
    const waiter = await block('BLPOP', k2, k1, '0')
    await transaction(
      ['RPUSH', k2, 'b'],
      ['DEL', k2],
      ['SET', k2, 'x'],
      ['RPUSH', k1, 'a'],
    )
    await expectNext(waiter, reexecutes ? WRONGTYPE : resp([k1, 'a']))
  })

  test('a key refilled with another type leaves the first type waiter blocked', async () => {
    const [key] = twoKeys()
    const zset = await block('BZPOPMIN', key, '0')
    const list = await block('BLPOP', key, '0')
    await transaction(
      ['ZADD', key, '1', 'm'],
      ['ZREM', key, 'm'],
      ['RPUSH', key, 'l'],
    )
    await expectNext(list, resp([key, 'l']))
    await send(writer, ['ZADD', key, '2', 'n'])
    await expectNext(zset, resp([key, 'n', '2']))
  })

  test('each ready key goes to the client that blocked on it first', async () => {
    const [k1, k2] = twoKeys()
    const onSecond = await block('BLPOP', k2, '0')
    const onFirst = await block('BLPOP', k1, '0')
    const onBoth = await block('BLPOP', k2, k1, '0')
    await transaction(['RPUSH', k2, 'b'], ['RPUSH', k1, 'a'])
    await expectNext(onSecond, resp([k2, 'b']))
    await expectNext(onFirst, resp([k1, 'a']))
    await expectStillBlocked(onBoth, k1)
  })

  test('XREADGROUP waiters share out the ready streams', async () => {
    const [s1, s2] = twoKeys()
    for (const key of [s1, s2]) {
      await send(writer, ['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM'])
    }
    const read = ['XREADGROUP', 'GROUP', 'g', 'c', 'BLOCK', '0', 'STREAMS']
    const onSecond = await block(...read, s2, '>')
    const onFirst = await block(...read, s1, '>')
    const onBoth = await block(...read, s2, s1, '>', '>')
    await transaction(
      ['XADD', s2, '1-1', 'f', 'b'],
      ['XADD', s1, '1-1', 'f', 'a'],
    )
    await expectNext(onSecond, resp([[s2, [['1-1', ['f', 'b']]]]]))
    // A read stream still exists, so from 7.2 the ready `s2` re-executes the
    // command of the client blocked on both, which finds `s1`'s entry.
    const [served, waiting] = reexecutes ? [onBoth, onFirst] : [onFirst, onBoth]
    await expectNext(served, resp([[s1, [['1-1', ['f', 'a']]]]]))
    await send(writer, ['XADD', s1, '2-1', 'f', 'c'])
    await expectNext(waiting, resp([[s1, [['2-1', ['f', 'c']]]]]))
  })

  test('a key BLMOVE makes ready is served after the ones ready before it', async () => {
    const [source, target] = twoKeys()
    const other = `ready:other:${randomKey()}`
    const mover = await block('BLMOVE', source, target, 'LEFT', 'LEFT', '0')
    const onBoth = await block('BLPOP', target, other, '0')
    const onTarget = await block('BLPOP', target, '0')
    await transaction(['RPUSH', source, '1'], ['RPUSH', other, '2'])
    await expectNext(mover, resp('1'))
    if (reexecutes) {
      await expectNext(onBoth, resp([target, '1']))
      await expectStillBlocked(onTarget, target)
      return
    }
    await expectNext(onBoth, resp([other, '2']))
    await expectNext(onTarget, resp([target, '1']))
  })

  // An end time past LLONG_MAX: refused from 7.2, never reached before.
  const HUGE_SECONDS = '9223372036854775'
  const HUGE_MS = '9223372036854775807'
  const push = (key: string) => ['RPUSH', key, 'v']
  const zadd = (key: string) => ['ZADD', key, '1', 'v']
  const xadd = (key: string) => ['XADD', key, '1-1', 'f', 'v']
  const entry = ['1-1', ['f', 'v']]
  const hugeTimeouts: Array<{
    command: (key: string) => string[]
    write: (key: string) => string[]
    reply: (key: string) => Reply
    since70?: boolean
  }> = [
    {
      command: key => ['BLPOP', key, HUGE_SECONDS],
      write: push,
      reply: key => [key, 'v'],
    },
    {
      command: key => ['BRPOPLPUSH', key, `${key}:to`, HUGE_SECONDS],
      write: push,
      reply: () => 'v',
    },
    {
      command: key => ['BZPOPMIN', key, HUGE_SECONDS],
      write: zadd,
      reply: key => [key, 'v', '1'],
    },
    {
      command: key => ['BLMPOP', HUGE_SECONDS, '1', key, 'LEFT'],
      write: push,
      reply: key => [key, ['v']],
      since70: true,
    },
    {
      command: key => ['XREAD', 'BLOCK', HUGE_MS, 'STREAMS', key, '$'],
      write: xadd,
      reply: key => [[key, [entry]]],
    },
    {
      command: key =>
        `XREADGROUP GROUP g c BLOCK ${HUGE_MS} STREAMS ${key} >`.split(' '),
      write: xadd,
      reply: key => [[key, [entry]]],
    },
  ]

  for (const { command, write, reply, since70 } of hugeTimeouts) {
    const [name] = command('key')
    test(`${name}: a timeout past the end of time`, async t => {
      if (since70 && !hasMultiPop) return t.skip(`no ${name} before 7.0`)
      const [key] = twoKeys()
      if (name === 'XREADGROUP') {
        await send(writer, ['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM'])
      }
      if (reexecutes) {
        await expectReply(writer, command(key), OUT_OF_RANGE)
        return
      }
      const waiter = await block(...command(key))
      await send(writer, write(key))
      await expectNext(waiter, resp(reply(key)))
    })
  }

  test('a timeout past the end of time does not block inside MULTI', async () => {
    const [key] = twoKeys()
    await expectReply(writer, ['MULTI'], '+OK\r\n')
    await expectReply(writer, ['BLPOP', key, HUGE_SECONDS], '+QUEUED\r\n')
    await expectReply(
      writer,
      ['EXEC'],
      `*1\r\n${reexecutes ? OUT_OF_RANGE : '*-1\r\n'}`,
    )
  })
})

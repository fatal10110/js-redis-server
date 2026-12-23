import assert from 'node:assert/strict'
import { after, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { expectReply, send } from '../raw-tcp/helpers'
import { RawRedisConnection, respText } from '../raw-tcp/raw-connection'

/**
 * SWAPDB byte for byte (#339): its replies, what moves with the keys, and what
 * it does to the clients watching or blocked on keys of either database.
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'
const reexecutes = !legacy && activeProfile !== 'redis-7.0'
const hasFieldTtl =
  activeProfile === 'redis-7.4' ||
  activeProfile === 'redis-8.0' ||
  activeProfile === 'valkey-9.0'

// Databases no other suite selects: SWAPDB moves every key they hold.
const A = '9'
const B = '10'
const UNUSED = '8'

const OK = '+OK\r\n'
const INVALID_FIRST = '-ERR invalid first DB index\r\n'
const INVALID_SECOND = '-ERR invalid second DB index\r\n'
const OUT_OF_RANGE = '-ERR DB index is out of range\r\n'
const WRONG_ARITY = "-ERR wrong number of arguments for 'swapdb' command\r\n"
const TIMED_OUT = '*-1\r\n'

type Reply = string | Reply[]

/** RESP2 bulk strings and arrays of them. */
function resp(reply: Reply): string {
  if (typeof reply === 'string') {
    return `$${Buffer.byteLength(reply)}\r\n${reply}\r\n`
  }
  return `*${reply.length}\r\n${reply.map(resp).join('')}`
}

describe(`SWAPDB (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let inA: RawRedisConnection
  let inB: RawRedisConnection
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
    inA = await connect(A)
    inB = await connect(B)
  })

  after(async () => {
    for (const connection of connections) connection.close()
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(database: string): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    await expectReply(connection, ['SELECT', database], OK)
    return connection
  }

  async function expectNext(
    conn: RawRedisConnection,
    expected: string,
  ): Promise<void> {
    assert.strictEqual((await conn.readRawFrame()).toString(), expected)
  }

  const swap = () => expectReply(inA, ['SWAPDB', A, B], OK)

  test('swaps the keys, and swaps them back', async () => {
    const key = `swapdb:${randomKey()}`
    const onlyInA = `swapdb:${randomKey()}`
    await expectReply(inA, ['SET', key, 'a'], OK)
    await expectReply(inB, ['SET', key, 'b'], OK)
    await expectReply(inA, ['SET', onlyInA, 'a'], OK)

    await swap()
    await expectReply(inA, ['GET', key], resp('b'))
    await expectReply(inB, ['GET', key], resp('a'))
    await expectReply(inA, ['EXISTS', onlyInA], ':0\r\n')
    await expectReply(inB, ['GET', onlyInA], resp('a'))

    await swap()
    await expectReply(inA, ['GET', key], resp('a'))
    await expectReply(inB, ['GET', key], resp('b'))
    await expectReply(inA, ['GET', onlyInA], resp('a'))
  })

  test('a database swapped with itself stays as it is', async () => {
    const key = `swapdb:${randomKey()}`
    await expectReply(inA, ['SET', key, 'a'], OK)
    await expectReply(inA, ['SWAPDB', A, A], OK)
    await expectReply(inA, ['GET', key], resp('a'))
  })

  test('a TTL moves with its key', async () => {
    const key = `swapdb:${randomKey()}`
    await expectReply(inA, ['SET', key, 'a', 'PX', '300'], OK)
    await expectReply(inB, ['SET', key, 'b'], OK)
    await swap()
    await expectReply(inA, ['TTL', key], ':-1\r\n')
    inB.write(commandFrame('PTTL', key))
    const ttl = Number(await inB.readFrame())
    assert.ok(ttl > 0 && ttl <= 300, `unexpected PTTL ${ttl}`)

    await delay(320)
    await expectReply(inB, ['EXISTS', key], ':0\r\n')
    await expectReply(inA, ['GET', key], resp('b'))
  })

  test(
    'a hash field TTL moves with its key',
    { skip: hasFieldTtl ? false : 'no hash field TTLs' },
    async () => {
      const key = `swapdb:${randomKey()}`
      await send(inA, ['HSET', key, 'f', '1', 'g', '2'])
      await expectReply(
        inA,
        ['HPEXPIRE', key, '100', 'FIELDS', '1', 'f'],
        '*1\r\n:1\r\n',
      )
      await swap()
      await delay(130)
      await expectReply(inB, ['HGETALL', key], resp(['g', '2']))
    },
  )

  test('argument errors', async () => {
    const cases: [string[], string][] = [
      [['a', '1'], INVALID_FIRST],
      [['a', 'b'], INVALID_FIRST],
      [['2147483648', '0'], INVALID_FIRST],
      [['9223372036854775808', '0'], INVALID_FIRST],
      [['1.5', '0'], INVALID_FIRST],
      [['01', '0'], INVALID_FIRST],
      [['', '0'], INVALID_FIRST],
      [['0', 'b'], INVALID_SECOND],
      [['99', 'b'], INVALID_SECOND],
      [['0', '-2147483649'], INVALID_SECOND],
      [['16', '0'], OUT_OF_RANGE],
      [['0', '16'], OUT_OF_RANGE],
      [['-1', '0'], OUT_OF_RANGE],
      [['16', '16'], OUT_OF_RANGE],
      [[], WRONG_ARITY],
      [['0'], WRONG_ARITY],
      [['0', '1', '2'], WRONG_ARITY],
    ]
    for (const [args, expected] of cases) {
      await expectReply(inA, ['SWAPDB', ...args], expected)
    }
  })

  test('inside MULTI its errors wait for EXEC', async () => {
    await expectReply(inA, ['MULTI'], OK)
    for (const args of [
      [A, B],
      ['a', '1'],
      ['0', '99'],
      [A, B],
    ]) {
      await expectReply(inA, ['SWAPDB', ...args], '+QUEUED\r\n')
    }
    await expectReply(
      inA,
      ['EXEC'],
      `*4\r\n${OK}${INVALID_FIRST}${OUT_OF_RANGE}${OK}`,
    )
  })

  test('from a script', async () => {
    const key = `swapdb:${randomKey()}`
    await expectReply(inA, ['SET', key, 'a'], OK)
    const call = (...args: string[]) => [
      'EVAL',
      "return redis.pcall('SWAPDB', ARGV[1], ARGV[2])",
      '0',
      ...args,
    ]
    await expectReply(inA, call(A, B), OK)
    await expectReply(inB, ['GET', key], resp('a'))
    await expectReply(inA, call('a', '1'), INVALID_FIRST)
    await expectReply(inA, call('0', '99'), OUT_OF_RANGE)
  })

  test('no keyspace notification and no invalidation', async () => {
    const key = `swapdb:${randomKey()}`
    const listener = await connect(A)
    const tracker = await connect(A)
    await expectReply(inA, ['SET', key, 'a'], OK)
    inA.write(commandFrame('CONFIG', 'GET', 'notify-keyspace-events'))
    const flags = respText(
      ((await inA.readFrame()) as [string, string])[1] ?? '',
    )
    await expectReply(
      inA,
      ['CONFIG', 'SET', 'notify-keyspace-events', 'KEA'],
      OK,
    )
    try {
      await send(listener, ['PSUBSCRIBE', `__keyspace@*__:${key}`])
      await send(tracker, ['HELLO', '3'])
      await expectReply(tracker, ['CLIENT', 'TRACKING', 'ON'], OK)
      await expectReply(tracker, ['GET', key], resp('a'))
      await swap()

      // The next push each gets is for the write after the swap.
      await expectReply(tracker, ['PING'], '+PONG\r\n')
      await expectReply(inB, ['SET', key, 'b'], OK)
      const pattern = `__keyspace@*__:${key}`
      const channel = `__keyspace@${B}__:${key}`
      await expectNext(listener, resp(['pmessage', pattern, channel, 'set']))
      await expectNext(tracker, `>2\r\n${resp('invalidate')}${resp([key])}`)
    } finally {
      await expectReply(
        inA,
        ['CONFIG', 'SET', 'notify-keyspace-events', flags],
        OK,
      )
    }
  })

  describe('a WATCH in either database', () => {
    const cases: { name: string; a: boolean; b: boolean; aborts: boolean }[] = [
      { name: 'a key of A only', a: true, b: false, aborts: true },
      { name: 'a key of B only', a: false, b: true, aborts: true },
      { name: 'a key of both', a: true, b: true, aborts: true },
      { name: 'a key of neither', a: false, b: false, aborts: false },
    ]

    async function expectExec(aborts: boolean, swapped: string[]) {
      for (const watcher of [inA, inB]) {
        await expectReply(watcher, ['WATCH', ...watched], OK)
      }
      await expectReply(inA, ['SWAPDB', ...swapped], OK)
      for (const watcher of [inA, inB]) {
        await expectReply(watcher, ['MULTI'], OK)
        await expectReply(watcher, ['PING'], '+QUEUED\r\n')
        await expectReply(
          watcher,
          ['EXEC'],
          aborts ? '*-1\r\n' : '*1\r\n+PONG\r\n',
        )
      }
    }
    let watched: string[] = []

    for (const { name, a, b, aborts } of cases) {
      test(`${name} ${aborts ? 'aborts' : 'commits'}`, async () => {
        const key = `swapdb:${randomKey()}`
        watched = [key]
        if (a) await expectReply(inA, ['SET', key, 'v'], OK)
        if (b) await expectReply(inB, ['SET', key, 'v'], OK)
        await expectExec(aborts, [A, B])
      })
    }

    test('commits when a database is swapped with itself', async () => {
      const key = `swapdb:${randomKey()}`
      watched = [key]
      await expectReply(inA, ['SET', key, 'v'], OK)
      await expectExec(false, [A, A])
    })

    test('commits when only an unswapped database holds the key', async () => {
      const key = `swapdb:${randomKey()}`
      await expectReply(inA, ['SET', key, 'v'], OK)
      await expectReply(inB, ['WATCH', key], OK)
      await expectReply(inA, ['SWAPDB', B, UNUSED], OK)
      await expectReply(inB, ['MULTI'], OK)
      await expectReply(inB, ['PING'], '+QUEUED\r\n')
      await expectReply(inB, ['EXEC'], '*1\r\n+PONG\r\n')
      await expectReply(inA, ['SWAPDB', B, UNUSED], OK)
    })
  })

  describe('blocked clients', () => {
    type Blocked = { conn: RawRedisConnection; id: string }

    /** Block in `database`, and wait until the server lists it as blocked. */
    async function block(
      database: string,
      ...args: string[]
    ): Promise<Blocked> {
      const conn = await connect(database)
      conn.write(commandFrame('CLIENT', 'ID'))
      const id = String(await conn.readFrame())
      conn.write(commandFrame(...args))

      const deadline = Date.now() + 5000
      for (;;) {
        inA.write(commandFrame('CLIENT', 'LIST'))
        const line = respText(await inA.readFrame())
          .split('\n')
          .find(entry => entry.startsWith(`id=${id} `))
        if (line && / flags=\w*b/.test(line)) return { conn, id }
        assert.ok(Date.now() < deadline, `${args.join(' ')} never blocked`)
        await delay(10)
      }
    }

    /** Nothing was sent to it: its first reply is that of CLIENT UNBLOCK. */
    async function expectStillBlocked({ conn, id }: Blocked): Promise<void> {
      await expectReply(inA, ['CLIENT', 'UNBLOCK', id], ':1\r\n')
      await expectNext(conn, TIMED_OUT)
    }

    async function swapTwice(): Promise<void> {
      await expectReply(inA, ['MULTI'], OK)
      await expectReply(inA, ['SWAPDB', A, B], '+QUEUED\r\n')
      await expectReply(inA, ['SWAPDB', A, B], '+QUEUED\r\n')
      await expectReply(inA, ['EXEC'], `*2\r\n${OK}${OK}`)
    }

    test('of both databases are served what the other one held', async () => {
      const key = `swapdb:${randomKey()}`
      const other = `swapdb:${randomKey()}`
      const waiterInA = await block(A, 'BLPOP', key, '0')
      const waiterInB = await block(B, 'BLPOP', other, '0')
      await expectReply(inB, ['RPUSH', key, 'b'], ':1\r\n')
      await expectReply(inA, ['RPUSH', other, 'a'], ':1\r\n')
      await swap()
      await expectNext(waiterInA.conn, resp([key, 'b']))
      await expectNext(waiterInB.conn, resp([other, 'a']))
      await expectReply(inA, ['EXISTS', key], ':0\r\n')
      await expectReply(inB, ['EXISTS', other], ':0\r\n')
    })

    test('in BLMOVE and BZPOPMIN', async () => {
      const list = `swapdb:${randomKey()}`
      const zset = `swapdb:${randomKey()}`
      const target = `swapdb:${randomKey()}`
      const mover = await block(A, 'BLMOVE', list, target, 'LEFT', 'RIGHT', '0')
      const popper = await block(A, 'BZPOPMIN', zset, '0')
      await expectReply(inB, ['RPUSH', list, 'v'], ':1\r\n')
      await expectReply(inB, ['ZADD', zset, '1', 'm'], ':1\r\n')
      await swap()
      await expectNext(mover.conn, resp('v'))
      await expectNext(popper.conn, resp([zset, 'm', '1']))
      await expectReply(inA, ['LRANGE', target, '0', '-1'], resp(['v']))
    })

    test('one element goes to the client that blocked first', async () => {
      const key = `swapdb:${randomKey()}`
      const first = await block(A, 'BLPOP', key, '0')
      const second = await block(A, 'BLPOP', key, '0')
      await expectReply(inB, ['RPUSH', key, 'v'], ':1\r\n')
      await swap()
      await expectNext(first.conn, resp([key, 'v']))
      await expectStillBlocked(second)
    })

    test('a swap in a script serves them too', async () => {
      const key = `swapdb:${randomKey()}`
      const waiter = await block(A, 'BLPOP', key, '0')
      await expectReply(inB, ['RPUSH', key, 'v'], ':1\r\n')
      await expectReply(
        inA,
        ['EVAL', "return redis.call('SWAPDB', ARGV[1], ARGV[2])", '0', A, B],
        OK,
      )
      await expectNext(waiter.conn, resp([key, 'v']))
    })

    test('a list waiter stays blocked without a list to pop', async () => {
      const missing = `swapdb:${randomKey()}`
      const string = `swapdb:${randomKey()}`
      const twice = `swapdb:${randomKey()}`
      const onMissing = await block(A, 'BLPOP', missing, '0')
      const onString = await block(A, 'BLPOP', string, '0')
      await expectReply(inB, ['SET', string, 'v'], OK)
      await swap()
      await expectStillBlocked(onMissing)
      await expectStillBlocked(onString)

      const onTwice = await block(A, 'BLPOP', twice, '0')
      await expectReply(inB, ['RPUSH', twice, 'v'], ':1\r\n')
      await swapTwice()
      await expectStillBlocked(onTwice)
    })

    test('XREAD is served entries past the id it waits after', async () => {
      const cases = [
        { lastInA: undefined, inB: '5-1', served: true },
        { lastInA: '5-1', inB: '9-1', served: true },
        { lastInA: '9-1', inB: '5-1', served: false },
      ]
      for (const { lastInA, inB: id, served } of cases) {
        const key = `swapdb:${randomKey()}`
        if (lastInA) await send(inA, ['XADD', key, lastInA, 'f', 'a'])
        const waiter = await block(
          A,
          'XREAD',
          'BLOCK',
          '0',
          'STREAMS',
          key,
          '$',
        )
        await send(inB, ['XADD', key, id, 'f', 'b'])
        await swap()
        if (served) {
          await expectNext(waiter.conn, resp([[key, [[id, ['f', 'b']]]]]))
        } else {
          await expectStillBlocked(waiter)
        }
      }
    })

    describe('in XREADGROUP', () => {
      const noSuchGroup = (key: string) =>
        `-NOGROUP No such key '${key}' or consumer group 'g' in XREADGROUP with GROUP option\r\n`
      const GROUP_GONE =
        '-NOGROUP the consumer group this client was blocked on no longer exists\r\n'
      const UNBLOCKED = '-UNBLOCKED the stream key no longer exists\r\n'
      const WRONGTYPE =
        '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'

      const cases: {
        name: string
        /** What database B holds at the key. */
        setup: (key: string) => string[][]
        /** The reply; none when the client stays blocked. */
        reply: (key: string) => string | undefined
      }[] = [
        {
          name: 'the key is gone',
          setup: () => [],
          reply: key => {
            if (reexecutes) return noSuchGroup(key)
            return legacy ? undefined : UNBLOCKED
          },
        },
        {
          name: 'the key is a string',
          setup: key => [['SET', key, 'v']],
          reply: () => {
            if (reexecutes) return WRONGTYPE
            return legacy ? undefined : UNBLOCKED
          },
        },
        {
          name: 'the stream has no such group',
          setup: key => [['XADD', key, '1-1', 'f', 'v']],
          reply: key => (reexecutes ? noSuchGroup(key) : GROUP_GONE),
        },
        {
          name: 'the group has a new entry',
          setup: key => [
            ['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM'],
            ['XADD', key, '1-1', 'f', 'v'],
          ],
          reply: key => resp([[key, [['1-1', ['f', 'v']]]]]),
        },
        {
          name: 'the group has nothing new',
          setup: key => [['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM']],
          reply: () => undefined,
        },
      ]

      async function blockOnGroup(key: string): Promise<Blocked> {
        await expectReply(
          inA,
          ['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM'],
          OK,
        )
        return block(
          A,
          'XREADGROUP',
          'GROUP',
          'g',
          'c',
          'BLOCK',
          '0',
          'STREAMS',
          key,
          '>',
        )
      }

      for (const { name, setup, reply } of cases) {
        test(name, async () => {
          const key = `swapdb:${randomKey()}`
          const waiter = await blockOnGroup(key)
          for (const command of setup(key)) await send(inB, command)
          await swap()
          const expected = reply(key)
          if (expected === undefined) await expectStillBlocked(waiter)
          else await expectNext(waiter.conn, expected)
        })
      }

      test('the stream is back when the transaction ends', async () => {
        const waiter = await blockOnGroup(`swapdb:${randomKey()}`)
        await swapTwice()
        await expectStillBlocked(waiter)
      })
    })
  })
})

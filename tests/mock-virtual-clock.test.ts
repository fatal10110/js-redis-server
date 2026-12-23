import { afterEach, describe, test } from 'node:test'
import assert from 'node:assert'
import Redis from 'ioredis'
import { InMemoryRedisClient, type RedisNativeReply } from '../src'
import { ServerClock, createRedisCommandExecutor } from '../src/internal'
import {
  createRedisMock,
  type CreateRedisMockOptions,
  type RedisMock,
} from '../src/mock'
import type { RedisServerState } from '../src/state'

// mock.advanceTime() / setTime() (#722). A mock-only API: the expected values
// are the documented ones. No test here waits for real time to pass; a wait
// that does not follow the clock runs into the timeout of its test.

const HOUR = 3_600_000
const TIMEOUT = { timeout: 10_000 }

let mock: RedisMock
const clients: InMemoryRedisClient[] = []
const sockets: Redis[] = []

afterEach(async () => {
  for (const client of clients.splice(0)) client.close()
  for (const socket of sockets.splice(0)) socket.disconnect()
  await mock?.close()
})

async function newMock(
  options?: CreateRedisMockOptions,
): Promise<InMemoryRedisClient> {
  mock = await createRedisMock(options)
  return connect()
}

function connect(server = servers()[0]): InMemoryRedisClient {
  const client = new InMemoryRedisClient({
    server,
    executor: createRedisCommandExecutor({ compatibility: server.profile }),
  })
  clients.push(client)
  return client
}

function servers(): RedisServerState[] {
  return mock.nodes?.map(node => node.server) ?? [mock.state!]
}

/** Until a client is blocked: only then does its wait follow the clock. */
async function untilBlocked(client: InMemoryRedisClient): Promise<void> {
  while (!/blocked_clients:[1-9]/.test(await text(client, 'INFO', 'clients'))) {
    await new Promise(resolve => setImmediate(resolve))
  }
}

async function text(
  client: InMemoryRedisClient,
  ...command: [string, ...string[]]
): Promise<string> {
  return String(await client.command(...command))
}

function assertNear(actual: unknown, expected: number, slack = 5_000): void {
  const value = Number(actual)
  assert.ok(
    value >= expected && value <= expected + slack,
    `${value} is not in ${expected}..${expected + slack}`,
  )
}

/** A flat field, value, ... reply as an object. */
function fields(reply: RedisNativeReply): Record<string, unknown> {
  const list = reply as RedisNativeReply[]
  const entries: [string, unknown][] = []
  for (let i = 0; i < list.length; i += 2) {
    entries.push([String(list[i]), list[i + 1]])
  }
  return Object.fromEntries(entries)
}

describe('advanceTime: expiry', () => {
  test('keys and hash fields expire', async () => {
    const client = await newMock()
    await client.command('SET', 'k', 'v', 'EX', 100)
    await client.command('SET', 'later', 'v', 'EX', 1000)
    await client.command('HSET', 'h', 'gone', '1', 'kept', '2')
    await client.command('HEXPIRE', 'h', 100, 'FIELDS', 1, 'gone')

    await mock.advanceTime(99_000)
    assert.strictEqual(await text(client, 'GET', 'k'), 'v')
    await mock.advanceTime(1_000)

    assert.strictEqual(await client.command('GET', 'k'), null)
    assert.strictEqual(await client.command('HGET', 'h', 'gone'), null)
    assert.strictEqual(await text(client, 'HGET', 'h', 'kept'), '2')
    const ttl = Number(await client.command('PTTL', 'later'))
    assert.ok(ttl > 890_000 && ttl <= 900_000, `PTTL is ${ttl}`)
  })

  test('a deadline set after the move counts from the moved clock', async () => {
    const client = await newMock()
    await mock.advanceTime(HOUR)
    await mock.seed([{ key: 's', type: 'string', value: 'v', ttlMs: 60_000 }])
    await client.command('SET', 'k', 'v', 'PX', 60_000)
    await client.command('HSETEX', 'h', 'EX', 60, 'FIELDS', 1, 'f', 'v')

    for (const key of ['s', 'k']) {
      const ttl = Number(await client.command('PTTL', key))
      assert.ok(ttl > 50_000 && ttl <= 60_000, `PTTL ${key} is ${ttl}`)
      assertNear(
        await client.command('PEXPIRETIME', key),
        Date.now() + HOUR + 50_000,
        10_000,
      )
    }
    assert.deepStrictEqual(
      await client.command('HTTL', 'h', 'FIELDS', 1, 'f'),
      [60],
    )
  })

  test('the sweep removes the keys and publishes `expired`, before it resolves', async () => {
    const client = await newMock()
    await client.command('CONFIG', 'SET', 'notify-keyspace-events', 'Ex')
    await client.command('SET', 'k', 'v', 'EX', 100)
    const events: string[] = []
    mock.state!.getDatabase(0).subscribe(event => {
      if (event.type === 'evict') events.push(event.key.toString())
    })
    const subscriber = connect()
    await subscriber.command('SUBSCRIBE', '__keyevent@0__:expired')

    await mock.advanceTime(100_000)

    assert.deepStrictEqual(events, ['k'])
    assert.strictEqual(mock.state!.getDatabase(0).storedEntries().length, 0)
    for await (const push of subscriber.pushes()) {
      assert.deepStrictEqual((push as RedisNativeReply[]).map(String), [
        'message',
        '__keyevent@0__:expired',
        'k',
      ])
      break
    }
  })

  test('every node of a cluster follows, its replicas included', async () => {
    await newMock({ cluster: { masters: 3, replicas: 1 } })
    const names = ['a', 'b', 'c', 'd', 'e', 'f']
    await mock.seed(
      names.map(key => ({ key, type: 'string', value: 'v', ttlMs: 100_000 })),
    )
    const stored = () =>
      servers().map(server => server.getDatabase(0).storedEntries().length)
    assert.strictEqual(
      stored().reduce((sum, count) => sum + count, 0),
      names.length * 2,
    )

    await mock.advanceTime(100_000)

    assert.deepStrictEqual(stored(), [0, 0, 0, 0, 0, 0])
    assert.strictEqual(new Set(servers().map(server => server.clock)).size, 1)
  })
})

describe('advanceTime: waits', () => {
  const WAITS: [
    name: string,
    command: [string, ...string[]],
    reply: unknown,
  ][] = [
    ['BLPOP', ['BLPOP', 'l', '3600'], null],
    ['XREAD BLOCK', ['XREAD', 'BLOCK', '3600000', 'STREAMS', 's', '$'], null],
    ['WAIT', ['WAIT', '1', '3600000'], 0],
    // Longer than one timer of Node's.
    ['BLPOP of 40 days', ['BLPOP', 'l', '3456000'], null],
  ]
  for (const [name, command, reply] of WAITS) {
    test(`${name} times out`, TIMEOUT, async () => {
      const client = await newMock()
      const pending = connect().command(...command)
      await untilBlocked(client)

      const timeoutMs = name.includes('days') ? 960 * HOUR : HOUR
      await mock.advanceTime(timeoutMs - 60_000)
      assert.match(await text(client, 'INFO', 'clients'), /blocked_clients:1/)
      await mock.advanceTime(60_000)

      assert.strictEqual(await pending, reply)
    })
  }

  test('a wait can still be served after a move', TIMEOUT, async () => {
    const client = await newMock()
    const pending = connect().command('BLPOP', 'l', 3600)
    await untilBlocked(client)
    await mock.advanceTime(1_000_000)
    await client.command('RPUSH', 'l', 'v')
    assert.deepStrictEqual(((await pending) as unknown[]).map(String), [
      'l',
      'v',
    ])
  })

  test('a real client over TCP times out', TIMEOUT, async () => {
    const client = await newMock()
    const socket = new Redis(mock.port, mock.host)
    sockets.push(socket)
    const pending = socket.blpop('l', 3600)
    await untilBlocked(client)
    await mock.advanceTime(HOUR)
    assert.strictEqual(await pending, null)
  })

  test('CLIENT PAUSE ends', TIMEOUT, async () => {
    const client = await newMock()
    const other = connect()
    await client.command('CLIENT', 'PAUSE', HOUR)
    let done = false
    const pending = other.command('PING').then(reply => {
      done = true
      return reply
    })
    await mock.advanceTime(HOUR - 60_000)
    await new Promise(resolve => setImmediate(resolve))
    assert.strictEqual(done, false)
    await mock.advanceTime(60_000)
    assert.strictEqual(String(await pending), 'PONG')
  })
})

describe('advanceTime: idle times and timestamps', () => {
  test('stream consumers and pending entries', async () => {
    const client = await newMock()
    await client.command('XADD', 's', '1-1', 'f', 'v')
    await client.command('XGROUP', 'CREATE', 's', 'g', '0')
    const read = ['GROUP', 'g', 'alice', 'STREAMS', 's', '>']
    await client.command('XREADGROUP', ...read)
    const claim = async (command: string, ...rest: string[]) =>
      (await client.command(
        command,
        's',
        'g',
        'bob',
        String(HOUR),
        ...rest,
      )) as RedisNativeReply[]
    assert.deepStrictEqual(await claim('XCLAIM', '1-1'), [])

    await mock.advanceTime(HOUR)

    const [consumer] = (await client.command(
      'XINFO',
      'CONSUMERS',
      's',
      'g',
    )) as RedisNativeReply[]
    assertNear(fields(consumer).idle, HOUR)
    assertNear(fields(consumer).inactive, HOUR)
    const pending = ['XPENDING', 's', 'g', 'IDLE', String(HOUR), '-', '+', '9']
    const [entry] = (await client.command(
      pending[0],
      ...pending.slice(1),
    )) as RedisNativeReply[][]
    assertNear(entry[2], HOUR)

    assert.strictEqual((await claim('XCLAIM', '1-1')).length, 1)
    await mock.advanceTime(HOUR)
    const [, claimed] = await claim('XAUTOCLAIM', '0')
    assert.strictEqual((claimed as RedisNativeReply[]).length, 1)
  })

  test('CLIENT LIST age and idle, OBJECT IDLETIME', async () => {
    const client = await newMock()
    const idler = connect()
    await idler.command('SET', 'k', 'v')
    await mock.advanceTime(HOUR)

    const lines = (await text(client, 'CLIENT', 'LIST')).split('\n')
    const line = lines.find(each => each.includes('cmd=set'))
    assertNear(/ age=(\d+)/.exec(line!)?.[1], 3600, 5)
    assertNear(/ idle=(\d+)/.exec(line!)?.[1], 3600, 5)
    const own = await text(client, 'CLIENT', 'INFO')
    assertNear(/ age=(\d+)/.exec(own)?.[1], 3600, 5)
    assertNear(/ idle=(\d+)/.exec(own)?.[1], 0, 5)
    assertNear(await client.command('OBJECT', 'IDLETIME', 'k'), 3600, 5)
  })

  test('TIME, XADD ids, LASTSAVE and MONITOR lines', async () => {
    const client = await newMock()
    const monitor = connect()
    await monitor.command('MONITOR')
    await mock.setTime(new Date('2040-01-01T00:00:00Z'))
    const seconds = Date.UTC(2040, 0, 1) / 1000

    const [now] = (await client.command('TIME')) as RedisNativeReply[]
    assertNear(String(now), seconds, 5)
    const id = await text(client, 'XADD', 's', '*', 'f', 'v')
    assertNear(id.split('-')[0], seconds * 1000)
    await client.command('SAVE')
    assertNear(await client.command('LASTSAVE'), seconds, 5)
    for await (const push of monitor.pushes()) {
      // The two clocks MONITOR combines may differ by up to a second.
      assertNear(String(push).split(' ')[0], seconds - 1, 6)
      break
    }
  })
})

test('ACL LOG ages follow the clock', async () => {
  const client = await newMock()
  await mock.advanceTime(HOUR)
  await client.command('AUTH', 'nobody', 'wrong').catch(() => {})
  await mock.advanceTime(HOUR)

  const [entry] = (await client.command('ACL', 'LOG')) as RedisNativeReply[]
  assertNear(fields(entry)['age-seconds'], 3600, 5)
})

test('CLUSTER NODES pong times follow the clock', async () => {
  await newMock({ cluster: { masters: 2 } })
  const socket = new Redis(mock.port, mock.host)
  sockets.push(socket)
  await mock.advanceTime(HOUR)

  const nodes = String(await socket.cluster('NODES'))
  const pong = Math.max(
    ...nodes
      .trim()
      .split('\n')
      .map(line => Number(line.split(' ')[5])),
  )
  assertNear(pong, Date.now() + HOUR - 5_000, 10_000)
})

describe('setTime', () => {
  test('moves to a time and goes on from there', async () => {
    const client = await newMock()
    await client.command('SET', 'k', 'v', 'PXAT', Date.UTC(2090, 0, 2))
    await mock.setTime(Date.UTC(2090, 0, 1))
    assert.strictEqual(await text(client, 'GET', 'k'), 'v')
    assertNear(mock.state!.clock.now(), Date.UTC(2090, 0, 1))
    await mock.setTime(new Date(Date.UTC(2090, 0, 2)))
    assert.strictEqual(await client.command('GET', 'k'), null)
  })

  test(
    'back in time, deadlines keep their absolute time',
    TIMEOUT,
    async () => {
      const client = await newMock()
      const start = Date.now()
      await client.command('SET', 'k', 'v', 'PXAT', start + HOUR)
      const pending = connect().command('BLPOP', 'l', 60)
      await untilBlocked(client)

      await mock.setTime(start - 10 * HOUR)
      const ttl = Number(await client.command('PTTL', 'k'))
      assert.ok(ttl > 11 * HOUR - 5_000 && ttl <= 11 * HOUR, `PTTL is ${ttl}`)
      await mock.setTime(start)
      assert.match(await text(client, 'INFO', 'clients'), /blocked_clients:1/)
      await mock.setTime(start + 70_000)
      assert.strictEqual(await pending, null)
    },
  )

  test('refuses what is not a time', async () => {
    await newMock()
    const before = mock.state!.clock.now()
    for (const ms of [-1, 1.5, NaN, Infinity, 1e300]) {
      await assert.rejects(mock.advanceTime(ms), /Invalid time/, String(ms))
      await assert.rejects(mock.setTime(ms), /Invalid time/, String(ms))
    }
    await assert.rejects(mock.setTime(new Date('nope')), /Invalid time NaN/)
    assertNear(mock.state!.clock.now(), before)
  })
})

describe('the clock of a mock', () => {
  test('is its own: another mock keeps the real time', async () => {
    await newMock()
    const other = await createRedisMock()
    try {
      await mock.advanceTime(HOUR)
      assertNear(other.state!.clock.now(), Date.now() - 1_000)
    } finally {
      await other.close()
    }
  })

  test('reset() puts it back and lifts a CLIENT PAUSE, flush() does not', async () => {
    const client = await newMock()
    await mock.advanceTime(HOUR)
    await mock.flush()
    assertNear(mock.state!.clock.now(), Date.now() + HOUR - 1_000)
    await client.command('CLIENT', 'PAUSE', 100)

    await mock.reset()

    assertNear(mock.state!.clock.now(), Date.now() - 1_000)
    assert.strictEqual(String(await client.command('PING')), 'PONG')
  })

  for (const command of [
    ['BLPOP', 'l', '3600'],
    ['WAIT', '1', '3600000'],
  ] satisfies [string, ...string[]][]) {
    test(
      `reset() leaves a blocked ${command[0]} the time it had left`,
      TIMEOUT,
      async () => {
        const client = await newMock()
        await mock.advanceTime(10 * HOUR)
        let done = false
        const pending = connect()
          .command(...command)
          .then(() => {
            done = true
          })
        await untilBlocked(client)

        await mock.reset()
        await mock.advanceTime(HOUR - 60_000)
        await new Promise(resolve => setImmediate(resolve))
        assert.strictEqual(done, false)
        await mock.advanceTime(60_000)
        await pending
      },
    )
  }

  test('reset() puts LASTSAVE back on every node', async () => {
    await newMock({ cluster: { masters: 2 } })
    await mock.advanceTime(10 * HOUR)
    const nodes = servers().map(server => connect(server))
    for (const node of nodes) await node.command('SAVE')

    await mock.reset()

    for (const node of nodes) {
      const now = Math.floor(Date.now() / 1000)
      assertNear(await node.command('LASTSAVE'), now - 5, 5)
    }
  })

  test('reads Date.now() anew, so a faked Date still moves it', t => {
    t.mock.timers.enable({ apis: ['Date'], now: 1_000 })
    const clock = new ServerClock()
    clock.advance(500)
    t.mock.timers.tick(10)
    assert.strictEqual(clock.now(), 1_510)
    clock.reset()
    assert.strictEqual(clock.now(), 1_010)
  })
})

import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { expectReply } from './helpers'
import { RawRedisConnection } from './raw-connection'

/**
 * CLIENT KILL frees a blocked client at once: its command is not served any
 * more, so an element written around the kill goes to the next waiter or
 * stays (#744). Blocked clients are served after a command, or after a whole
 * EXEC, so only a plain write before the kill still serves the victim, whose
 * reply is then lost with the connection.
 */
const testRunner = new TestRunner()

describe(`Raw TCP CLIENT KILL of a blocked client (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  /** A new client blocked in the first of `commands`. */
  async function block(
    ...commands: string[][]
  ): Promise<[RawRedisConnection, string]> {
    const conn = await connect()
    conn.write(commandFrame('CLIENT', 'ID'))
    const id = String(await conn.readFrame())
    conn.write(Buffer.concat(commands.map(args => commandFrame(...args))))

    const deadline = Date.now() + 5000
    const blocked = new RegExp(`^id=${id} .* flags=\\S*b`, 'm')
    for (;;) {
      writer.write(commandFrame('CLIENT', 'LIST'))
      if (blocked.test(String(await writer.readFrame()))) return [conn, id]
      assert.ok(Date.now() < deadline, `client ${id} never blocked`)
      await delay(10)
    }
  }

  /** Send `commands` in one write and return their raw replies. */
  async function pipeline(commands: string[][]): Promise<string[]> {
    writer.write(Buffer.concat(commands.map(args => commandFrame(...args))))
    const replies: string[] = []
    for (let i = 0; i < commands.length; i++) {
      replies.push((await writer.readRawFrame()).toString())
    }
    return replies
  }

  function bulk(value: string): string {
    return `$${value.length}\r\n${value}\r\n`
  }

  const kill = (id: string) => ['CLIENT', 'KILL', 'ID', id]

  const kinds = [
    {
      name: 'BLPOP',
      park: (key: string) => ['BLPOP', key, '0'],
      write: (key: string) => ['RPUSH', key, 'v'],
      served: (key: string) => `*2\r\n${bulk(key)}${bulk('v')}`,
      left: 0,
    },
    {
      name: 'BZPOPMIN',
      park: (key: string) => ['BZPOPMIN', key, '0'],
      write: (key: string) => ['ZADD', key, '1', 'v'],
      served: (key: string) => `*3\r\n${bulk(key)}${bulk('v')}${bulk('1')}`,
      left: 0,
    },
    {
      name: 'BLMOVE',
      park: (key: string) => ['BLMOVE', key, `${key}:d`, 'LEFT', 'RIGHT', '0'],
      write: (key: string) => ['RPUSH', key, 'v'],
      served: () => bulk('v'),
      left: 0,
    },
    {
      name: 'XREAD BLOCK',
      park: (key: string) => ['XREAD', 'BLOCK', '0', 'STREAMS', key, '$'],
      write: (key: string) => ['XADD', key, '1-1', 'f', 'v'],
      served: (key: string) =>
        `*1\r\n*2\r\n${bulk(key)}*1\r\n*2\r\n${bulk('1-1')}*2\r\n${bulk('f')}${bulk('v')}`,
      left: 1,
    },
  ]

  for (const { name, park, write, served, left } of kinds) {
    const orders = [
      [
        'MULTI, CLIENT KILL, write, EXEC',
        (key: string, id: string) => [
          ['MULTI'],
          kill(id),
          write(key),
          ['EXEC'],
        ],
      ],
      [
        'MULTI, write, CLIENT KILL, EXEC',
        (key: string, id: string) => [
          ['MULTI'],
          write(key),
          kill(id),
          ['EXEC'],
        ],
      ],
      [
        'CLIENT KILL, write in one pipeline',
        (key: string, id: string) => [kill(id), write(key)],
      ],
    ] as const

    for (const [order, commands] of orders) {
      test(`${name}: ${order} serves the next waiter`, async () => {
        const key = `kill-blocked:${randomKey()}`
        const [victim, id] = await block(park(key))
        const [next] = await block(park(key))

        await pipeline(commands(key, id))
        assert.strictEqual((await victim.readUntilClose()).toString(), '')
        assert.strictEqual((await next.readRawFrame()).toString(), served(key))
        await expectReply(writer, ['EXISTS', key], `:${left}\r\n`)
        await expectReply(
          writer,
          ['EXISTS', `${key}:d`],
          name === 'BLMOVE' ? ':1\r\n' : ':0\r\n',
        )
        await pipeline([['DEL', key, `${key}:d`]])
      })
    }
  }

  test('XREADGROUP: the entry goes to the next consumer', async () => {
    const key = `kill-blocked:${randomKey()}`
    const read = (consumer: string) =>
      `XREADGROUP GROUP g ${consumer} BLOCK 0 STREAMS ${key} >`.split(' ')
    await expectReply(
      writer,
      ['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM'],
      '+OK\r\n',
    )
    const [victim, id] = await block(read('a'))
    const [next] = await block(read('b'))

    await pipeline([
      ['MULTI'],
      ['XADD', key, '1-1', 'f', 'v'],
      kill(id),
      ['EXEC'],
    ])
    assert.strictEqual((await victim.readUntilClose()).toString(), '')
    await next.readRawFrame()
    await expectReply(
      writer,
      ['XPENDING', key, 'g'],
      `*4\r\n:1\r\n${bulk('1-1')}${bulk('1-1')}*1\r\n*2\r\n${bulk('b')}${bulk('1')}`,
    )
    await pipeline([['DEL', key]])
  })

  test('without another waiter the element stays, and the victim runs nothing more', async () => {
    const key = `kill-blocked:${randomKey()}`
    const [victim, id] = await block(
      ['BLPOP', key, '0'],
      ['SET', `${key}:s`, '1'],
    )
    await pipeline([['MULTI'], ['RPUSH', key, 'v'], kill(id), ['EXEC']])
    assert.strictEqual((await victim.readUntilClose()).toString(), '')
    await expectReply(writer, ['LLEN', key], ':1\r\n')
    await expectReply(writer, ['EXISTS', `${key}:s`], ':0\r\n')
    await pipeline([['DEL', key]])
  })

  test('a push before the kill in one pipeline is taken, but not answered', async () => {
    const key = `kill-blocked:${randomKey()}`
    const [victim, id] = await block(['BLPOP', key, '0'])
    const [next] = await block(['BLPOP', key, '0'])

    assert.deepStrictEqual(
      await pipeline([['RPUSH', key, 'v'], kill(id), ['LLEN', key]]),
      [':1\r\n', ':1\r\n', ':0\r\n'],
    )
    assert.strictEqual((await victim.readUntilClose()).toString(), '')

    await pipeline([['RPUSH', key, 'w']])
    assert.strictEqual(
      (await next.readRawFrame()).toString(),
      `*2\r\n${bulk(key)}${bulk('w')}`,
    )
  })

  test('the victim is out of CLIENT LIST at once', async () => {
    const key = `kill-blocked:${randomKey()}`
    const [victim, id] = await block(['BLPOP', key, '0'])
    const [killed, list] = await pipeline([kill(id), ['CLIENT', 'LIST']])
    assert.strictEqual(killed, ':1\r\n')
    assert.doesNotMatch(list, new RegExp(`^id=${id} `, 'm'))
    assert.strictEqual((await victim.readUntilClose()).toString(), '')
  })
})

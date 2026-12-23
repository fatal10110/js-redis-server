import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { expectReply } from './helpers'
import { RawRedisConnection } from './raw-connection'

/**
 * CLIENT UNBLOCK id [TIMEOUT|ERROR] byte for byte (#725). The blocked client
 * gets its command's own timeout reply, or an UNBLOCKED error, and is out of
 * the blocked state at once: a write after it, also in the same EXEC, does
 * not serve it. Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4,
 * 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()

const UNBLOCKED = '-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n'
const NOT_INTEGER = '-ERR value is not an integer or out of range\r\n'
const BAD_REASON = '-ERR CLIENT UNBLOCK reason should be TIMEOUT or ERROR\r\n'

const legacy = activeProfile === 'redis-6.2'
/** Valkey 8.1+ reads the reason only when it is the last argument. */
const ignoresExtraArgs = activeProfile === 'valkey-9.0'

describe(`Raw TCP CLIENT UNBLOCK (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let caller: RawRedisConnection
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
    caller = await connect()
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

  async function connectWithId(
    protocol: 2 | 3 = 2,
  ): Promise<[RawRedisConnection, string]> {
    const conn = await connect()
    if (protocol === 3) {
      conn.write(commandFrame('HELLO', '3'))
      await conn.readRawFrame()
    }
    conn.write(commandFrame('CLIENT', 'ID'))
    return [conn, String(await conn.readFrame())]
  }

  async function isBlocked(id: string): Promise<boolean> {
    caller.write(commandFrame('CLIENT', 'LIST'))
    const list = String(await caller.readFrame())
    return new RegExp(`^id=${id} .* flags=\\S*b`, 'm').test(list)
  }

  /** A new client blocked in the first of `commands`. */
  async function block(
    commands: string[][],
    protocol: 2 | 3 = 2,
  ): Promise<[RawRedisConnection, string]> {
    const [conn, id] = await connectWithId(protocol)
    conn.write(Buffer.concat(commands.map(args => commandFrame(...args))))
    const deadline = Date.now() + 5000
    while (!(await isBlocked(id))) {
      assert.ok(Date.now() < deadline, `client ${id} never blocked`)
      await delay(10)
    }
    return [conn, id]
  }

  /** Send `commands` in one write and return their raw replies. */
  async function pipeline(commands: string[][]): Promise<string[]> {
    caller.write(Buffer.concat(commands.map(args => commandFrame(...args))))
    const replies: string[] = []
    for (let i = 0; i < commands.length; i++) {
      replies.push((await caller.readRawFrame()).toString())
    }
    return replies
  }

  async function nextReply(conn: RawRedisConnection): Promise<string> {
    return (await conn.readRawFrame()).toString()
  }

  const unblock = (id: string, ...reason: string[]) => [
    'CLIENT',
    'UNBLOCK',
    id,
    ...reason,
  ]

  const blocking: Record<string, (key: string) => string> = {
    BLPOP: key => `BLPOP ${key} 0`,
    BRPOP: key => `BRPOP ${key} 0`,
    BRPOPLPUSH: key => `BRPOPLPUSH ${key} ${key}:d 0`,
    BLMOVE: key => `BLMOVE ${key} ${key}:d LEFT RIGHT 0`,
    BZPOPMIN: key => `BZPOPMIN ${key} 0`,
    BZPOPMAX: key => `BZPOPMAX ${key} 0`,
    'XREAD BLOCK': key => `XREAD BLOCK 0 STREAMS ${key} $`,
    'XREADGROUP BLOCK': key => `XREADGROUP GROUP g c BLOCK 0 STREAMS ${key} >`,
    ...(!legacy && {
      BLMPOP: key => `BLMPOP 0 1 ${key} LEFT`,
      BZMPOP: key => `BZMPOP 0 1 ${key} MIN`,
    }),
  }

  for (const [name, command] of Object.entries(blocking)) {
    test(`${name}: nil for TIMEOUT and by default, UNBLOCKED for ERROR`, async () => {
      const key = `unblock:${randomKey()}`
      if (name === 'XREADGROUP BLOCK') {
        await expectReply(
          caller,
          ['XGROUP', 'CREATE', key, 'g', '$', 'MKSTREAM'],
          '+OK\r\n',
        )
      }
      const args = command(key).split(' ')
      const rows: Array<[string[], 2 | 3, string]> = [
        [[], 2, '*-1\r\n'],
        [['TIMEOUT'], 2, '*-1\r\n'],
        [['timeout'], 3, '_\r\n'],
        [['ERROR'], 2, UNBLOCKED],
        [['error'], 3, UNBLOCKED],
      ]
      for (const [reason, protocol, expected] of rows) {
        const [conn, id] = await block([args], protocol)
        await expectReply(caller, unblock(id, ...reason), ':1\r\n')
        assert.strictEqual(await nextReply(conn), expected)
        await expectReply(conn, ['ECHO', 'x'], '$1\r\nx\r\n')
      }
      await pipeline([['DEL', key]])
    })
  }

  test('the client is not blocked any more, and runs what it had pipelined', async () => {
    const key = `unblock:${randomKey()}`
    const [conn, id] = await block([['BLPOP', key, '0'], ['PING']])
    assert.deepStrictEqual(
      await pipeline([
        unblock(id),
        unblock(id, 'ERROR'),
        ['RPUSH', key, 'v'],
        ['LLEN', key],
      ]),
      [':1\r\n', ':0\r\n', ':1\r\n', ':1\r\n'],
    )
    assert.strictEqual(await nextReply(conn), '*-1\r\n')
    assert.strictEqual(await nextReply(conn), '+PONG\r\n')
    assert.strictEqual(await isBlocked(id), false)
    await pipeline([['DEL', key]])
  })

  test('a client served by a write before it is not blocked', async () => {
    const key = `unblock:${randomKey()}`
    const [conn, id] = await block([['BLPOP', key, '0']])
    assert.deepStrictEqual(await pipeline([['RPUSH', key, 'v'], unblock(id)]), [
      ':1\r\n',
      ':0\r\n',
    ])
    assert.strictEqual(
      await nextReply(conn),
      `*2\r\n$${key.length}\r\n${key}\r\n$1\r\nv\r\n`,
    )
  })

  for (const pushFirst of [true, false]) {
    test(`in EXEC it wins over a push ${pushFirst ? 'before' : 'after'} it`, async () => {
      const key = `unblock:${randomKey()}`
      for (const [reason, expected] of [
        ['TIMEOUT', '*-1\r\n'],
        ['ERROR', UNBLOCKED],
      ]) {
        const [conn, id] = await block([['BLPOP', key, '0']])
        const queued = [['RPUSH', key, 'v'], unblock(id, reason)]
        if (!pushFirst) queued.reverse()
        const replies = await pipeline([
          ['MULTI'],
          ...queued,
          unblock(id),
          ['EXEC'],
          ['LLEN', key],
          ['DEL', key],
        ])
        assert.deepStrictEqual(replies.slice(4), [
          '*3\r\n:1\r\n:1\r\n:0\r\n',
          ':1\r\n',
          ':1\r\n',
        ])
        assert.strictEqual(await nextReply(conn), expected)
      }
    })
  }

  test('in EXEC the pushed element goes to the next waiter', async () => {
    const key = `unblock:${randomKey()}`
    const [conn, id] = await block([['BLPOP', key, '0']])
    const [next] = await block([['BLPOP', key, '0']])
    await pipeline([['MULTI'], ['RPUSH', key, 'v'], unblock(id), ['EXEC']])
    assert.strictEqual(await nextReply(conn), '*-1\r\n')
    assert.strictEqual(
      await nextReply(next),
      `*2\r\n$${key.length}\r\n${key}\r\n$1\r\nv\r\n`,
    )
    await expectReply(caller, ['EXISTS', key], ':0\r\n')
  })

  test('0 for a client that is not blocked', async () => {
    const [idle, idleId] = await connectWithId()
    await expectReply(caller, unblock(idleId), ':0\r\n')
    await expectReply(idle, unblock(idleId, 'ERROR'), ':0\r\n')

    idle.write(commandFrame('SUBSCRIBE', `unblock:${randomKey()}`))
    await idle.readRawFrame()
    await expectReply(caller, unblock(idleId), ':0\r\n')

    // A blocking command queued in MULTI does not block.
    const [multi, multiId] = await connectWithId()
    await expectReply(multi, ['MULTI'], '+OK\r\n')
    await expectReply(
      multi,
      ['BLPOP', `unblock:${randomKey()}`, '0'],
      '+QUEUED\r\n',
    )
    await expectReply(caller, unblock(multiId), ':0\r\n')
    await expectReply(multi, ['EXEC'], '*1\r\n*-1\r\n')

    for (const id of ['0', '-1', '9223372036854775807']) {
      await expectReply(caller, unblock(id), ':0\r\n')
    }
  })

  test('the reason is checked before the id', async () => {
    await expectReply(caller, unblock('abc', 'foo'), BAD_REASON)
    await expectReply(caller, unblock('1', ''), BAD_REASON)
    await expectReply(caller, unblock('abc', 'TIMEOUT'), NOT_INTEGER)
    await expectReply(caller, unblock('9223372036854775808'), NOT_INTEGER)
  })

  test('argument count', async () => {
    const syntax = (name: string) =>
      `-ERR ${legacy ? 'U' : 'u'}nknown subcommand or wrong number of arguments for '${name}'. Try CLIENT HELP.\r\n`
    await expectReply(
      caller,
      ['CLIENT', 'UNBLOCK'],
      legacy
        ? syntax('UNBLOCK')
        : "-ERR wrong number of arguments for 'client|unblock' command\r\n",
    )
    if (!ignoresExtraArgs) {
      await expectReply(caller, unblock('0', 'TIMEOUT', 'x'), syntax('UNBLOCK'))
      await expectReply(
        caller,
        ['CLIENT', 'unblock', 'abc', 'x', 'y'],
        syntax('unblock'),
      )
      return
    }

    await expectReply(caller, unblock('0', 'foo', 'bar'), ':0\r\n')
    await expectReply(caller, unblock('abc', 'x', 'y'), NOT_INTEGER)
    const [conn, id] = await block([['BLPOP', `unblock:${randomKey()}`, '0']])
    await expectReply(caller, unblock(id, 'ERROR', 'x'), ':1\r\n')
    assert.strictEqual(await nextReply(conn), '*-1\r\n')
  })

  // Redis 6.2 - 8.0 and valkey 8.0 crash on this one, so only valkey 9.0's
  // answer can be checked.
  test(
    '0 for a client CLIENT PAUSE holds back',
    {
      skip:
        testRunner.backend === 'real' &&
        activeProfile !== 'valkey-9.0' &&
        'the real server crashes',
    },
    async () => {
      const key = `unblock:${randomKey()}`
      const [conn, id] = await connectWithId()
      await expectReply(caller, ['CLIENT', 'PAUSE', '5000', 'WRITE'], '+OK\r\n')
      try {
        conn.write(commandFrame('SET', key, 'v'))
        await delay(100)
        await expectReply(caller, unblock(id), ':0\r\n')
        await expectReply(caller, unblock(id, 'ERROR'), ':0\r\n')
      } finally {
        await expectReply(caller, ['CLIENT', 'UNPAUSE'], '+OK\r\n')
      }
      assert.strictEqual(await nextReply(conn), '+OK\r\n')
      await pipeline([['DEL', key]])
    },
  )

  if (!legacy) {
    test('COMMAND INFO client|unblock', async () => {
      const statuses = (...names: string[]) =>
        `*${names.length}\r\n${names.map(name => `+${name}\r\n`).join('')}`
      await expectReply(
        caller,
        ['COMMAND', 'INFO', 'client|unblock'],
        `*1\r\n*10\r\n$14\r\nclient|unblock\r\n:-3\r\n${statuses('admin', 'noscript', 'loading', 'stale')}:0\r\n:0\r\n:0\r\n${statuses('@admin', '@slow', '@dangerous', '@connection')}*0\r\n*0\r\n*0\r\n`,
      )
    })
  }
})

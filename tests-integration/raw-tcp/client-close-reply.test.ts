import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { expectReply } from './helpers'
import { RawRedisConnection } from './raw-connection'
import { invalidate } from './tracking-client'

/**
 * QUIT and a CLIENT KILL of the own connection close it once their reply is
 * written (`CLIENT_CLOSE_AFTER_REPLY`):
 *  - nothing is added to the output after them, so an EXEC that ran such a
 *    kill ends there, short of what its header counts (#731);
 *  - with the reply dropped by CLIENT REPLY nothing is written, and the
 *    connection stays open, its input ignored (#760). A protocol error, whose
 *    error reply is dropped the same way, does that too (#802).
 *
 * That a connection is open and got nothing is shown by another client: it is
 * in CLIENT LIST with the `c` flag, and killing it ends an empty output.
 */
const testRunner = new TestRunner()
const pushCloses = activeProfile.startsWith('redis-')
// A database no other suite selects: some tests empty it.
const FLUSHED_DB = '12'

describe(`Raw TCP client marked for closing (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let other: RawRedisConnection
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
    other = await connect()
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

  async function connectWithId(): Promise<[RawRedisConnection, string]> {
    const conn = await connect()
    conn.write(commandFrame('CLIENT', 'ID'))
    return [conn, String(await conn.readFrame())]
  }

  function killOf(id: string): string[] {
    return ['CLIENT', 'KILL', 'ID', id, 'SKIPME', 'no']
  }

  function writeAll(conn: RawRedisConnection, commands: string[][]): void {
    conn.write(Buffer.concat(commands.map(args => commandFrame(...args))))
  }

  /** Wait for the pending close of client `id`; its CLIENT LIST line. */
  async function waitClosePending(id: string): Promise<string> {
    const deadline = Date.now() + 5000
    const pending = new RegExp(`^id=${id} .* flags=\\S*c.*`, 'm')
    for (;;) {
      other.write(commandFrame('CLIENT', 'LIST'))
      const list = String(await other.readFrame())
      const found = pending.exec(list)
      if (found) return found[0]
      assert.ok(Date.now() < deadline, `no pending close of ${id}:\n${list}`)
      await delay(10)
    }
  }

  async function expectOpenAndSilent(
    conn: RawRedisConnection,
    id: string,
  ): Promise<void> {
    await waitClosePending(id)
    await expectReply(other, ['CLIENT', 'KILL', 'ID', id], ':1\r\n')
    assert.strictEqual((await conn.readUntilClose()).toString(), '')
  }

  describe('CLIENT KILL of itself inside MULTI', () => {
    for (const protocol of ['2', '3']) {
      test(`EXEC ends with its reply, what follows still runs (RESP${protocol})`, async () => {
        const [conn, id] = await connectWithId()
        const key = `close-reply:${randomKey()}`
        conn.write(commandFrame('HELLO', protocol))
        await conn.readRawFrame()
        writeAll(conn, [
          ['MULTI'],
          ['PING', 'q'],
          killOf(id),
          ['SET', key, 'v'],
          ['LPUSH', key, 'wrongtype'],
          ['PING', 'r'],
          ['EXEC'],
          ['SET', key, 'after'],
        ])
        assert.strictEqual(
          (await conn.readUntilClose()).toString(),
          `+OK\r\n${'+QUEUED\r\n'.repeat(5)}*5\r\n$1\r\nq\r\n:1\r\n`,
        )
        await expectReply(other, ['GET', key], '$1\r\nv\r\n')
        await expectReply(other, ['DEL', key], ':1\r\n')
      })
    }

    test('EXEC is whole when the kill is its last command', async () => {
      const [conn, id] = await connectWithId()
      writeAll(conn, [['MULTI'], ['PING', 'q'], killOf(id), ['EXEC']])
      assert.strictEqual(
        (await conn.readUntilClose()).toString(),
        '+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n$1\r\nq\r\n:1\r\n',
      )
    })

    test('its own push from before the kill is sent, a later one is not', async () => {
      const [conn, id] = await connectWithId()
      const channel = `close-reply:${randomKey()}`
      conn.write(commandFrame('HELLO', '3'))
      await conn.readRawFrame()
      conn.write(commandFrame('SUBSCRIBE', channel))
      await conn.readRawFrame()
      writeAll(conn, [
        ['MULTI'],
        ['PUBLISH', channel, 'a'],
        killOf(id),
        ['PUBLISH', channel, 'b'],
        ['EXEC'],
      ])
      const push = `>3\r\n$7\r\nmessage\r\n$${channel.length}\r\n${channel}\r\n$1\r\na\r\n`
      // Before 7.2 a push is written as it is made, inside the array.
      const inline =
        activeProfile === 'redis-6.2' || activeProfile === 'redis-7.0'
      assert.strictEqual(
        (await conn.readUntilClose()).toString(),
        `+OK\r\n${'+QUEUED\r\n'.repeat(3)}*3\r\n` +
          (inline ? `${push}:1\r\n:1\r\n` : `:1\r\n:1\r\n${push}`),
      )
    })

    const queues: [string, (kill: string[], key: string) => string[][]][] = [
      ['SET, kill', (kill, key) => [['SET', key, 'v'], kill]],
      ['kill, SET', (kill, key) => [kill, ['SET', key, 'v']]],
      ['FLUSHDB, kill', kill => [['FLUSHDB'], kill]],
      ['kill, FLUSHDB', kill => [kill, ['FLUSHDB']]],
    ]
    for (const [name, queue] of queues) {
      test(`its own tracking invalidations are not sent (${name})`, async () => {
        const [conn, id] = await connectWithId()
        const key = `close-reply:${randomKey()}`
        conn.write(commandFrame('HELLO', '3'))
        await conn.readRawFrame()
        await expectReply(conn, ['SELECT', FLUSHED_DB], '+OK\r\n')
        await expectReply(conn, ['CLIENT', 'TRACKING', 'ON'], '+OK\r\n')
        await expectReply(conn, ['GET', key], '_\r\n')
        writeAll(conn, [['MULTI'], ...queue(killOf(id), key), ['EXEC']])
        assert.strictEqual(
          (await conn.readUntilClose()).toString(),
          `+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n${name.startsWith('kill') ? '' : '+OK\r\n'}:1\r\n`,
        )
      })
    }

    test('its tracking invalidations still reach a REDIRECT client', async () => {
      const [target, targetId] = await connectWithId()
      target.write(commandFrame('HELLO', '3'))
      await target.readRawFrame()
      const [conn, id] = await connectWithId()
      const key = `close-reply:${randomKey()}`
      await expectReply(
        conn,
        ['CLIENT', 'TRACKING', 'ON', 'REDIRECT', targetId],
        '+OK\r\n',
      )
      await expectReply(conn, ['GET', key], '$-1\r\n')
      writeAll(conn, [
        ['MULTI'],
        killOf(id),
        ['SET', key, 'v', 'PX', '5000'],
        ['EXEC'],
      ])
      assert.strictEqual(
        (await conn.readUntilClose()).toString(),
        '+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n',
      )
      assert.strictEqual(
        (await target.readRawFrame()).toString(),
        invalidate(key),
      )
    })
  })

  describe('with the reply dropped by CLIENT REPLY', () => {
    const closers = [
      ['QUIT', () => ['QUIT']],
      ['CLIENT KILL of itself', killOf],
    ] as const

    for (const [name, closer] of closers) {
      for (const mode of ['OFF', 'SKIP']) {
        test(`${name} under ${mode} leaves the connection open and ignores its input`, async () => {
          const [conn, id] = await connectWithId()
          const key = `close-reply:${randomKey()}`
          writeAll(conn, [
            ['CLIENT', 'REPLY', mode],
            closer(id),
            ['SET', key, '1'],
          ])
          await waitClosePending(id)
          writeAll(conn, [['PING'], ['SET', key, '2']])
          conn.write('*1\r\n!not a command\r\n')
          await expectOpenAndSilent(conn, id)
          await expectReply(other, ['EXISTS', key], ':0\r\n')
        })
      }

      test(`${name} closes when an earlier reply is still to be written`, async () => {
        const [conn, id] = await connectWithId()
        writeAll(conn, [
          ['PING', 'a'],
          ['CLIENT', 'REPLY', 'OFF'],
          closer(id),
          ['PING', 'b'],
        ])
        assert.strictEqual(
          (await conn.readUntilClose()).toString(),
          '$1\r\na\r\n',
        )
      })
    }

    test('a skip that is used up before QUIT does not hold it', async () => {
      const conn = await connect()
      writeAll(conn, [
        ['CLIENT', 'REPLY', 'SKIP'],
        ['PING'],
        ['QUIT'],
        ['PING'],
      ])
      assert.strictEqual((await conn.readUntilClose()).toString(), '+OK\r\n')
    })

    test('QUIT inside MULTI under OFF leaves the connection open', async () => {
      const [conn, id] = await connectWithId()
      writeAll(conn, [['CLIENT', 'REPLY', 'OFF'], ['MULTI'], ['QUIT']])
      await expectOpenAndSilent(conn, id)
    })

    test('EXEC with a CLIENT KILL of itself under OFF runs the queue and stays open', async () => {
      const [conn, id] = await connectWithId()
      const key = `close-reply:${randomKey()}`
      writeAll(conn, [
        ['CLIENT', 'REPLY', 'OFF'],
        ['MULTI'],
        ['PING', 'q'],
        killOf(id),
        ['SET', key, 'v'],
        ['EXEC'],
        ['SET', key, 'after'],
      ])
      await expectOpenAndSilent(conn, id)
      await expectReply(other, ['GET', key], '$1\r\nv\r\n')
      await expectReply(other, ['DEL', key], ':1\r\n')
    })

    // 6.2 answers QUIT before it looks commands up.
    const quits = [
      [[['CLIENT', 'REPLY', 'OFF'], ['PING']], 'ping'],
      [[['CLIENT', 'REPLY', 'OFF'], ['SELECT', '0'], ['MULTI']], 'multi'],
      [[['CLIENT', 'REPLY', 'SKIP']], 'client'],
    ] as const
    for (const [before, last] of quits) {
      test(`CLIENT LIST shows the last command of a client whose QUIT is not answered (after ${last})`, async () => {
        const [conn, id] = await connectWithId()
        writeAll(conn, [...before.map(args => [...args]), ['QUIT']])
        assert.match(
          await waitClosePending(id),
          activeProfile === 'redis-6.2'
            ? new RegExp(` cmd=${last} `)
            : / cmd=quit /,
        )
        await expectOpenAndSilent(conn, id)
      })
    }

    const badInput = [
      ['multibulk', '*1\r\n!x\r\n'],
      ['inline', 'a "b\r\n'],
    ] as const
    for (const [kind, bad] of badInput) {
      for (const mode of ['OFF', 'SKIP']) {
        test(`a protocol error (${kind}) under ${mode} is not answered and leaves the connection open`, async () => {
          const [conn, id] = await connectWithId()
          const key = `close-reply:${randomKey()}`
          writeAll(conn, [['CLIENT', 'REPLY', mode]])
          conn.write(bad)
          await waitClosePending(id)
          writeAll(conn, [
            ['CLIENT', 'REPLY', 'ON'],
            ['SET', key, '1'],
          ])
          await expectOpenAndSilent(conn, id)
          await expectReply(other, ['EXISTS', key], ':0\r\n')
        })
      }
    }

    test('a protocol error closes when an earlier reply is still to be written', async () => {
      const conn = await connect()
      conn.write(
        Buffer.concat([
          commandFrame('PING', 'a'),
          commandFrame('CLIENT', 'REPLY', 'OFF'),
          Buffer.from('*1\r\n!x\r\n'),
        ]),
      )
      assert.strictEqual(
        (await conn.readUntilClose()).toString(),
        '$1\r\na\r\n',
      )
    })

    test('the server closes when the client ends its side', async () => {
      const [conn, id] = await connectWithId()
      writeAll(conn, [['CLIENT', 'REPLY', 'OFF'], ['QUIT']])
      await waitClosePending(id)
      conn.end()
      assert.strictEqual((await conn.readUntilClose()).toString(), '')
    })

    test(`a published message is lost and ${pushCloses ? 'closes the connection' : 'leaves the connection open'}`, async () => {
      const [conn, id] = await connectWithId()
      const channel = `close-reply:${randomKey()}`
      conn.write(commandFrame('HELLO', '3'))
      await conn.readRawFrame()
      conn.write(commandFrame('SUBSCRIBE', channel))
      await conn.readRawFrame()
      writeAll(conn, [['CLIENT', 'REPLY', 'OFF'], ['QUIT']])
      await waitClosePending(id)
      await expectReply(other, ['PUBLISH', channel, 'm'], ':1\r\n')
      if (pushCloses) {
        assert.strictEqual((await conn.readUntilClose()).toString(), '')
        return
      }
      await expectOpenAndSilent(conn, id)
    })

    describe('its own pushes in an EXEC', () => {
      async function execUnderOff(
        queue: (channel: string, id: string) => string[][],
      ): Promise<[RawRedisConnection, string, (message: string) => string]> {
        const [conn, id] = await connectWithId()
        const channel = `close-reply:${randomKey()}`
        conn.write(commandFrame('HELLO', '3'))
        await conn.readRawFrame()
        conn.write(commandFrame('SUBSCRIBE', channel))
        await conn.readRawFrame()
        writeAll(conn, [
          ['CLIENT', 'REPLY', 'OFF'],
          ['MULTI'],
          ...queue(channel, id),
          ['EXEC'],
        ])
        return [
          conn,
          id,
          message =>
            `>3\r\n$7\r\nmessage\r\n$${channel.length}\r\n${channel}\r\n$${message.length}\r\n${message}\r\n`,
        ]
      }

      test('are delivered, without the EXEC reply', async () => {
        const [conn, , push] = await execUnderOff(channel => [
          ['PING', 'q'],
          ['PUBLISH', channel, 'a'],
          ['PUBLISH', channel, 'b'],
        ])
        for (const message of ['a', 'b']) {
          assert.strictEqual(
            (await conn.readRawFrame()).toString(),
            push(message),
          )
        }
        await expectReply(conn, ['CLIENT', 'REPLY', 'ON'], '+OK\r\n')
      })

      test('include the confirmations of a queued SUBSCRIBE, in order', async () => {
        const name = randomKey()
        const [conn, , push] = await execUnderOff(channel => [
          ['PUBLISH', channel, 'a'],
          ['SUBSCRIBE', `${name}1`, `${name}2`],
        ])
        const confirmed = ['1', '2'].map(
          (n, i) =>
            `>3\r\n$9\r\nsubscribe\r\n$${name.length + 1}\r\n${name}${n}\r\n:${i + 2}\r\n`,
        )
        // Before 7.2 a push is written as it is made.
        const expected =
          activeProfile === 'redis-6.2' || activeProfile === 'redis-7.0'
            ? [push('a'), ...confirmed]
            : [...confirmed, push('a')]
        for (const frame of expected) {
          assert.strictEqual((await conn.readRawFrame()).toString(), frame)
        }
        await expectReply(conn, ['CLIENT', 'REPLY', 'ON'], '+OK\r\n')
      })

      // A RESP2 subscriber cannot turn its replies on again.
      async function expectNothingMore(
        conn: RawRedisConnection,
        id: string,
      ): Promise<void> {
        await expectReply(other, ['CLIENT', 'KILL', 'ID', id], ':1\r\n')
        assert.strictEqual((await conn.readUntilClose()).toString(), '')
      }

      test('keep the protocol they were made in when a HELLO is queued after them', async () => {
        const [conn, id, push] = await execUnderOff(channel => [
          ['PUBLISH', channel, 'a'],
          ['HELLO', '2'],
          ['PUBLISH', channel, 'b'],
        ])
        for (const frame of [push('a'), push('b').replace('>', '*')]) {
          assert.strictEqual((await conn.readRawFrame()).toString(), frame)
        }
        await expectNothingMore(conn, id)
      })

      test('include confirmations in the protocol of their SUBSCRIBE', async () => {
        const name = randomKey()
        const [conn, id] = await execUnderOff(() => [
          ['SUBSCRIBE', `${name}1`],
          ['SUBSCRIBE', `${name}2`, `${name}3`],
          ['HELLO', '2'],
          ['SUBSCRIBE', `${name}4`],
        ])
        for (const [i, type] of ['>', '>', '>', '*'].entries()) {
          assert.strictEqual(
            (await conn.readRawFrame()).toString(),
            `${type}3\r\n$9\r\nsubscribe\r\n$${name.length + 1}\r\n${name}${i + 1}\r\n:${i + 2}\r\n`,
          )
        }
        await expectNothingMore(conn, id)
      })

      test('are delivered before a CLIENT KILL of itself closes, later ones are not', async () => {
        const [conn, , push] = await execUnderOff((channel, id) => [
          ['PUBLISH', channel, 'a'],
          killOf(id),
          ['PUBLISH', channel, 'b'],
        ])
        assert.strictEqual((await conn.readUntilClose()).toString(), push('a'))
      })

      test(`after a CLIENT KILL of itself are lost and ${pushCloses ? 'close the connection' : 'leave the connection open'}`, async () => {
        const [conn, id] = await execUnderOff((channel, id) => [
          killOf(id),
          ['PUBLISH', channel, 'a'],
        ])
        if (pushCloses) {
          assert.strictEqual((await conn.readUntilClose()).toString(), '')
          return
        }
        await expectOpenAndSilent(conn, id)
      })
    })
  })
})

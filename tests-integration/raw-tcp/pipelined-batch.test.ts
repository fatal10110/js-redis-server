import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { commandFrame, randomKey } from '../utils'
import { RawRedisConnection, respNumber } from './raw-connection'
import { send } from './helpers'

/**
 * Commands that reach the server in one chunk are answered in order, and their
 * replies leave together (#686). How many writes the server used is not visible
 * here (tests/core/resp2-reply-batching.test.ts pins that); these are the cases
 * where holding a reply back could lose it, delay it or reorder it.
 */
const testRunner = new TestRunner()

describe(`Raw TCP pipelined batch (${testRunner.getBackendName()})`, () => {
  let port: number

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  async function withConnection(
    run: (conn: RawRedisConnection) => Promise<void>,
  ): Promise<void> {
    const conn = await RawRedisConnection.connect('127.0.0.1', port)
    try {
      await run(conn)
    } finally {
      conn.close()
    }
  }

  test('answers replies, errors and a transaction in order', async () => {
    const key = `batch:${randomKey()}`
    await withConnection(async conn => {
      conn.write(
        Buffer.concat([
          commandFrame('SET', key, 'v'),
          commandFrame('INCR', key),
          commandFrame('MULTI'),
          commandFrame('GET', key),
          commandFrame('DEL', key),
          commandFrame('EXEC'),
          commandFrame('QUIT'),
        ]),
      )
      assert.strictEqual(
        (await conn.readUntilClose()).toString(),
        '+OK\r\n' +
          '-ERR value is not an integer or out of range\r\n' +
          '+OK\r\n+QUEUED\r\n+QUEUED\r\n' +
          '*2\r\n$1\r\nv\r\n:1\r\n' +
          '+OK\r\n',
      )
    })
  })

  test('sends the replies ahead of a blocking command while it blocks', async () => {
    const key = `batch:${randomKey()}`
    await withConnection(async conn => {
      conn.write(
        Buffer.concat([
          commandFrame('PING'),
          commandFrame('BLPOP', key, '0'),
          commandFrame('PING', 'after'),
        ]),
      )
      assert.strictEqual((await conn.readRawFrame()).toString(), '+PONG\r\n')

      await withConnection(other => send(other, ['RPUSH', key, 'v']))
      assert.strictEqual(
        (await conn.readRawFrame()).toString(),
        `*2\r\n$${key.length}\r\n${key}\r\n$1\r\nv\r\n`,
      )
      assert.strictEqual(
        (await conn.readRawFrame()).toString(),
        '$5\r\nafter\r\n',
      )
    })
  })

  test('encodes each reply in the protocol its command ran under', async () => {
    const key = `batch:${randomKey()}`
    await withConnection(async conn => {
      await send(conn, ['HSET', key, 'f', 'v'])
      conn.write(
        Buffer.concat([
          commandFrame('HGETALL', key),
          commandFrame('HELLO', '3'),
          commandFrame('HGETALL', key),
          commandFrame('DEL', key),
        ]),
      )
      assert.strictEqual(
        (await conn.readRawFrame()).toString(),
        '*2\r\n$1\r\nf\r\n$1\r\nv\r\n',
      )
      assert.strictEqual((await conn.readRawFrame()).toString()[0], '%')
      assert.strictEqual(
        (await conn.readRawFrame()).toString(),
        '%1\r\n$1\r\nf\r\n$1\r\nv\r\n',
      )
      assert.strictEqual((await conn.readRawFrame()).toString(), ':1\r\n')
    })
  })

  test('a client that kills itself still gets the replies before it', async () => {
    await withConnection(async conn => {
      conn.write(commandFrame('CLIENT', 'ID'))
      const id = respNumber(await conn.readFrame())
      conn.write(
        Buffer.concat([
          commandFrame('PING'),
          commandFrame('CLIENT', 'KILL', 'ID', String(id), 'SKIPME', 'no'),
          commandFrame('PING', 'never answered'),
        ]),
      )
      assert.strictEqual(
        (await conn.readUntilClose()).toString(),
        '+PONG\r\n:1\r\n',
      )
    })
  })

  test('a protocol error follows the replies to the valid commands', async () => {
    await withConnection(async conn => {
      conn.write(
        Buffer.concat([commandFrame('PING'), Buffer.from('*1\r\n$abc\r\n')]),
      )
      assert.strictEqual(
        (await conn.readUntilClose()).toString(),
        '+PONG\r\n-ERR Protocol error: invalid bulk length\r\n',
      )
    })
  })

  test('delivers a batch whose replies outgrow one write', async () => {
    const key = `batch:${randomKey()}`
    const value = 'x'.repeat(20_000)
    await withConnection(async conn => {
      await send(conn, ['SET', key, value])
      conn.write(
        Buffer.concat([
          ...Array.from({ length: 20 }, () => commandFrame('GET', key)),
          commandFrame('DEL', key),
          commandFrame('QUIT'),
        ]),
      )
      const replies = (await conn.readUntilClose()).toString()
      assert.ok(
        replies === `$20000\r\n${value}\r\n`.repeat(20) + ':1\r\n+OK\r\n',
        `unexpected replies (${replies.length} bytes)`,
      )
    })
  })
})

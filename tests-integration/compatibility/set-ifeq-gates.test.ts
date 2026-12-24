import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import {
  RawRedisConnection,
  respText,
  type RespWireValue,
} from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * SET key value IFEQ comparison-value (#871): new in Valkey 8.1 (valkey@8.1.0
 * t_string.c setGenericCommand), a syntax error on every Redis version and on
 * Valkey 8.0. It sets the key only when it holds a string equal to
 * `comparison-value` byte for byte; a missing key is never set. Checked against
 * valkey-server 8.0.0 / 8.1.0 / 9.0.0 and redis-server 6.2.14 / 7.0.15 / 7.2.4
 * / 7.4.4 / 8.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const supported = profile === 'valkey-9.0'
const NOT_SUPPORTED = 'SET IFEQ needs Valkey 8.1'

const OK = '+OK\r\n'
const NIL = '$-1\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const WRONGTYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const EXPIRE_TIME = "-ERR invalid expire time in 'set' command\r\n"

function bulk(text: string): string {
  return `$${Buffer.byteLength(text)}\r\n${text}\r\n`
}

describe(`SET IFEQ by profile (${profile}, ${testRunner.getBackendName()})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  after(async () => {
    for (const connection of connections) {
      connection.close()
    }
    connections.length = 0
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  test('a syntax error before Valkey 8.1', async t => {
    if (supported) {
      t.skip('SET IFEQ exists on Valkey 8.1+')
      return
    }
    const conn = await connect()
    const key = `ifeq:${randomKey()}`
    await expectReply(conn, ['SET', key, 'v'], OK)
    for (const options of [
      ['IFEQ', 'v'],
      ['ifeq', 'v'],
      ['IFEQ', 'nope'],
      ['IFEQ', 'v', 'GET'],
      ['IFEQ'],
    ]) {
      await expectReply(conn, ['SET', key, 'x', ...options], SYNTAX)
    }
    await expectReply(conn, ['GET', key], bulk('v'))
  })

  test('sets on a matching value only (Valkey 8.1+)', async t => {
    if (!supported) {
      t.skip(NOT_SUPPORTED)
      return
    }
    const conn = await connect()
    const key = `ifeq:${randomKey()}`
    await expectReply(conn, ['SET', key, 'v'], OK)
    await expectReply(conn, ['SET', key, 'w', 'IFEQ', 'v'], OK)
    await expectReply(conn, ['SET', key, 'x', 'IFEQ', 'nope'], NIL)
    await expectReply(conn, ['GET', key], bulk('w'))
    await expectReply(conn, ['SET', key, 'x', 'ifeq', 'w'], OK)
    await expectReply(conn, ['GET', key], bulk('x'))

    const missing = `ifeq:${randomKey()}:missing`
    await expectReply(conn, ['SET', missing, 'y', 'IFEQ', 'w'], NIL)
    await expectReply(conn, ['SET', missing, 'y', 'IFEQ', ''], NIL)
    await expectReply(conn, ['EXISTS', missing], ':0\r\n')

    // An integer-encoded value compares by its string form.
    const int = `ifeq:${randomKey()}:int`
    await expectReply(conn, ['SET', int, '5'], OK)
    await expectReply(conn, ['SET', int, '6', 'IFEQ', '05'], NIL)
    await expectReply(conn, ['SET', int, '6', 'IFEQ', '5'], OK)
    const empty = `ifeq:${randomKey()}:empty`
    await expectReply(conn, ['SET', empty, ''], OK)
    await expectReply(conn, ['SET', empty, 'a', 'IFEQ', ''], OK)
    await expectReply(conn, ['GET', empty], bulk('a'))
  })

  test('GET replies with the old value either way (Valkey 8.1+)', async t => {
    if (!supported) {
      t.skip(NOT_SUPPORTED)
      return
    }
    const conn = await connect()
    const key = `ifeq:${randomKey()}`
    await expectReply(conn, ['SET', key, 'w'], OK)
    await expectReply(conn, ['SET', key, 'x', 'IFEQ', 'nope', 'GET'], bulk('w'))
    await expectReply(conn, ['GET', key], bulk('w'))
    await expectReply(conn, ['SET', key, 'y', 'IFEQ', 'w', 'GET'], bulk('w'))
    await expectReply(conn, ['SET', key, 'z', 'GET', 'IFEQ', 'y'], bulk('y'))
    await expectReply(conn, ['GET', key], bulk('z'))

    const missing = `ifeq:${randomKey()}:missing`
    await expectReply(conn, ['SET', missing, 'y', 'IFEQ', 'w', 'GET'], NIL)
    await expectReply(conn, ['EXISTS', missing], ':0\r\n')
  })

  test('WRONGTYPE and syntax errors (Valkey 8.1+)', async t => {
    if (!supported) {
      t.skip(NOT_SUPPORTED)
      return
    }
    const conn = await connect()
    const list = `ifeq:${randomKey()}:list`
    await expectReply(conn, ['LPUSH', list, 'a'], ':1\r\n')
    await expectReply(conn, ['SET', list, 'y', 'IFEQ', 'a'], WRONGTYPE)
    await expectReply(conn, ['SET', list, 'y', 'IFEQ', 'a', 'GET'], WRONGTYPE)

    const key = `ifeq:${randomKey()}`
    await expectReply(conn, ['SET', key, 'y'], OK)
    for (const options of [
      ['IFEQ'],
      ['NX', 'IFEQ', 'y'],
      ['IFEQ', 'y', 'NX'],
      ['XX', 'IFEQ', 'y'],
      ['IFEQ', 'y', 'XX'],
      ['IFEQ', 'y', 'IFEQ', 'y'],
    ]) {
      await expectReply(conn, ['SET', key, 'z', ...options], SYNTAX)
    }
    // The argument after IFEQ is a value, whatever it spells.
    await expectReply(conn, ['SET', key, 'z', 'IFEQ', 'GET'], NIL)
    await expectReply(conn, ['SET', key, 'z', 'IFEQ', 'EX'], NIL)
    await expectReply(conn, ['GET', key], bulk('y'))
  })

  test('with an expire option (Valkey 8.1+)', async t => {
    if (!supported) {
      t.skip(NOT_SUPPORTED)
      return
    }
    const conn = await connect()
    const key = `ifeq:${randomKey()}`
    const deadline = '32503680000'
    await expectReply(conn, ['SET', key, 'a'], OK)
    await expectReply(
      conn,
      ['SET', key, 'b', 'IFEQ', 'nope', 'EXAT', deadline],
      NIL,
    )
    await expectReply(conn, ['TTL', key], ':-1\r\n')
    await expectReply(
      conn,
      ['SET', key, 'b', 'IFEQ', 'a', 'EXAT', deadline],
      OK,
    )
    await expectReply(conn, ['EXPIRETIME', key], `:${deadline}\r\n`)
    await expectReply(conn, ['SET', key, 'c', 'IFEQ', 'b', 'KEEPTTL'], OK)
    await expectReply(conn, ['EXPIRETIME', key], `:${deadline}\r\n`)
    await expectReply(conn, ['SET', key, 'd', 'IFEQ', 'c'], OK)
    await expectReply(conn, ['TTL', key], ':-1\r\n')

    // The time is checked before the condition and the type.
    const list = `ifeq:${randomKey()}:list`
    await expectReply(conn, ['LPUSH', list, 'a'], ':1\r\n')
    await expectReply(
      conn,
      ['SET', key, 'e', 'IFEQ', 'nope', 'EX', '0'],
      EXPIRE_TIME,
    )
    await expectReply(
      conn,
      ['SET', list, 'e', 'IFEQ', 'a', 'EX', '0'],
      EXPIRE_TIME,
    )

    // A deadline already past deletes the key, once the condition holds.
    await expectReply(conn, ['SET', key, 'e', 'IFEQ', 'nope', 'EXAT', '1'], NIL)
    await expectReply(conn, ['GET', key], bulk('d'))
    await expectReply(conn, ['SET', key, 'e', 'IFEQ', 'd', 'EXAT', '1'], OK)
    await expectReply(conn, ['EXISTS', key], ':0\r\n')
  })

  test('inside MULTI, from scripts and in RESP3 (Valkey 8.1+)', async t => {
    if (!supported) {
      t.skip(NOT_SUPPORTED)
      return
    }
    const conn = await connect()
    const key = `ifeq:${randomKey()}`
    await expectReply(conn, ['SET', key, 'a'], OK)
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['SET', key, 'b', 'IFEQ', 'a'], '+QUEUED\r\n')
    await expectReply(conn, ['SET', key, 'c', 'IFEQ', 'a'], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*2\r\n${OK}${NIL}`)

    const script =
      "return redis.pcall('SET', KEYS[1], ARGV[1], 'IFEQ', unpack(ARGV, 2))"
    await expectReply(conn, ['EVAL', script, '1', key, 'c', 'b'], OK)
    await expectReply(conn, ['EVAL', script, '1', key, 'd', 'b'], NIL)
    await expectReply(
      conn,
      ['EVAL', script, '1', key, 'd', 'b', 'GET'],
      bulk('c'),
    )

    const resp3 = await connect()
    resp3.write(commandFrame('HELLO', '3'))
    await resp3.readFrame()
    await expectReply(resp3, ['SET', key, 'd', 'IFEQ', 'b'], '_\r\n')
    await expectReply(resp3, ['SET', key, 'd', 'IFEQ', 'b', 'GET'], bulk('c'))
    const missing = `ifeq:${randomKey()}:missing`
    await expectReply(resp3, ['SET', missing, 'd', 'IFEQ', 'b', 'GET'], '_\r\n')
  })

  test('announces set and touches WATCH only when it sets (Valkey 8.1+)', async t => {
    if (!supported) {
      t.skip(NOT_SUPPORTED)
      return
    }
    const actor = await connect()
    const watcher = await connect()
    const subscriber = await connect()
    const key = `ifeq:${randomKey()}`
    const done = `ifeq:done:${key}`
    subscriber.write(commandFrame('SUBSCRIBE', `__keyspace@0__:${key}`, done))
    for (let i = 0; i < 2; i++) await subscriber.readFrame()

    await expectReply(actor, ['SET', key, 'a'], OK)
    await expectReply(
      actor,
      ['CONFIG', 'SET', 'notify-keyspace-events', 'KEA'],
      OK,
    )
    try {
      await expectReply(watcher, ['WATCH', key], OK)
      await expectReply(actor, ['SET', key, 'b', 'IFEQ', 'nope'], NIL)
      await expectReply(watcher, ['MULTI'], OK)
      await expectReply(watcher, ['EXISTS', key], '+QUEUED\r\n')
      await expectReply(watcher, ['EXEC'], '*1\r\n:1\r\n')

      await expectReply(watcher, ['WATCH', key], OK)
      await expectReply(actor, ['SET', key, 'b', 'IFEQ', 'a', 'EX', '100'], OK)
      await expectReply(watcher, ['MULTI'], OK)
      await expectReply(watcher, ['EXISTS', key], '+QUEUED\r\n')
      await expectReply(watcher, ['EXEC'], '*-1\r\n')
    } finally {
      await expectReply(
        actor,
        ['CONFIG', 'SET', 'notify-keyspace-events', ''],
        OK,
      )
    }
    await expectReply(actor, ['PUBLISH', done, 'x'], ':1\r\n')

    const events: string[] = []
    for (;;) {
      const frame = (await subscriber.readFrame()) as RespWireValue[]
      if (respText(frame[1]) === done) break
      events.push(respText(frame[2]))
    }
    assert.deepStrictEqual(events, ['set', 'expire'])
  })
})

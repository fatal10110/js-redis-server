import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * `stringmatchlen()` (redis@7.4.4 util.c:57-191): the empty string matches only
 * the empty pattern, and a pattern with more than 1000 `*` groups before its
 * end matches nothing on the versions that limit its recursion (#692). Checked
 * against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server
 * 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
/** Since redis 6.2.16, 7.2.6, 7.4.1 and valkey 7.2.7, 8.0.1. */
const limitsNesting = ['redis-7.4', 'redis-8.0', 'valkey-9.0'].includes(profile)

const EMPTY_BULK = '$0\r\n\r\n'
const EMPTY_SCAN = '*2\r\n$1\r\n0\r\n*0\r\n'
const SCAN_ALL = ['SCAN', '0', 'COUNT', '1000000', 'MATCH']

describe(`Glob matching edges (${testRunner.getBackendName()}, ${profile})`, () => {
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

  test('only a lone * finds the empty key, in KEYS and SCAN', async () => {
    const conn = await connect()
    const listsEmptyKey = async (...args: string[]) => {
      conn.write(commandFrame(...args))
      return (await conn.readRawFrame()).toString().includes(EMPTY_BULK)
    }

    await send(conn, ['SET', '', 'v'])
    try {
      await expectReply(conn, ['KEYS', ''], `*1\r\n${EMPTY_BULK}`)
      assert.strictEqual(await listsEmptyKey('KEYS', '*'), true)
      assert.strictEqual(await listsEmptyKey('KEYS', '**'), false)
      assert.strictEqual(await listsEmptyKey(...SCAN_ALL, '*'), true)
      assert.strictEqual(await listsEmptyKey(...SCAN_ALL, '**'), false)
      // The last MATCH counts, and `*` disables an earlier one.
      assert.strictEqual(
        await listsEmptyKey(...SCAN_ALL, 'x', 'MATCH', '*'),
        true,
      )

      const script = "return redis.pcall('KEYS', ARGV[1])"
      assert.strictEqual(await listsEmptyKey('EVAL', script, '0', '*'), true)
      assert.strictEqual(await listsEmptyKey('EVAL', script, '0', '**'), false)

      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, ['KEYS', '**'], '+QUEUED\r\n')
      assert.strictEqual(await listsEmptyKey('EXEC'), false)
    } finally {
      await send(conn, ['DEL', ''])
    }
  })

  test('only a lone * finds an empty field or member', async () => {
    const conn = await connect()
    const key = `glob:${randomKey()}`

    await send(conn, ['HSET', `${key}:h`, '', 'v'])
    await send(conn, ['SADD', `${key}:s`, ''])
    await send(conn, ['ZADD', `${key}:z`, '1', ''])

    for (const [scan, name, element] of [
      ['HSCAN', `${key}:h`, `*2\r\n${EMPTY_BULK}$1\r\nv\r\n`],
      ['SSCAN', `${key}:s`, `*1\r\n${EMPTY_BULK}`],
      ['ZSCAN', `${key}:z`, `*2\r\n${EMPTY_BULK}$1\r\n1\r\n`],
    ]) {
      const found = `*2\r\n$1\r\n0\r\n${element}`
      await expectReply(conn, [scan, name, '0', 'MATCH', '*'], found)
      await expectReply(conn, [scan, name, '0', 'MATCH', ''], found)
      await expectReply(conn, [scan, name, '0', 'MATCH', '**'], EMPTY_SCAN)
      await expectReply(conn, [scan, name, '0', 'MATCH', '?'], EMPTY_SCAN)
    }
  })

  test('no * pattern receives or lists the empty channel', async () => {
    const stars = await connect()
    const empty = await connect()
    const conn = await connect()

    await send(stars, ['PSUBSCRIBE', '*'])
    await send(stars, ['PSUBSCRIBE', '**'])
    await expectReply(conn, ['PUBLISH', '', 'm'], ':0\r\n')
    await expectReply(conn, ['PUBLISH', randomKey(), 'm'], ':2\r\n')
    // Leave no `*` subscriber to the other tests; its messages come first.
    stars.write(commandFrame('PUNSUBSCRIBE'))
    while (!(await stars.readRawFrame()).toString().endsWith(':0\r\n')) {
      // A pmessage, or the reply for the first of the two patterns.
    }

    await send(empty, ['PSUBSCRIBE', ''])
    await expectReply(conn, ['PUBLISH', '', 'm'], ':1\r\n')
    assert.strictEqual(
      (await empty.readRawFrame()).toString(),
      `*4\r\n$8\r\npmessage\r\n${EMPTY_BULK}${EMPTY_BULK}$1\r\nm\r\n`,
    )

    await send(empty, ['SUBSCRIBE', ''])
    await expectReply(conn, ['PUBSUB', 'CHANNELS', ''], `*1\r\n${EMPTY_BULK}`)
    for (const pattern of ['*', '**']) {
      conn.write(commandFrame('PUBSUB', 'CHANNELS', pattern))
      const reply = (await conn.readRawFrame()).toString()
      assert.ok(!reply.includes(EMPTY_BULK), `${pattern}: ${reply}`)
    }
  })

  test('answers patterns with many stars at once', async () => {
    const conn = await connect()
    const key = `glob:${randomKey()}`
    await send(conn, ['HSET', key, 'a'.repeat(200), 'v'])

    // Exponential in the number of stars for a plain backtracking matcher.
    await expectReply(
      conn,
      ['HSCAN', key, '0', 'MATCH', `${'a*'.repeat(60)}b`],
      EMPTY_SCAN,
    )
    // One recursion per star used to overflow the stack.
    await expectReply(conn, ['KEYS', '*a'.repeat(15000)], '*0\r\n')
  })

  test('the 1001st * group matches nothing where recursion is limited', async () => {
    const conn = await connect()
    const key = `glob:${randomKey()}`
    const field = 'a'.repeat(1001)
    await send(conn, ['HSET', key, field, 'v'])
    const found = `*2\r\n$1\r\n0\r\n*2\r\n$1001\r\n${field}\r\n$1\r\nv\r\n`
    const overLimit = limitsNesting ? EMPTY_SCAN : found

    for (const [pattern, expected] of [
      ['*a'.repeat(1000), found],
      ['*a'.repeat(1001), overLimit],
      // A star at the end does not recurse, nor do repeated ones.
      [`${'*a'.repeat(1000)}*`, found],
      [`${'*a'.repeat(1001)}*`, overLimit],
      [`${'*'.repeat(15000)}a`, found],
      ['**a'.repeat(1000), found],
      ['*?'.repeat(1000), found],
      ['*?'.repeat(1001), overLimit],
      ['*[a-c]'.repeat(1001), overLimit],
      ['*\\a'.repeat(1001), overLimit],
      // Stars that are not wildcards do not count.
      [`${'[*a]'.repeat(500)}${'*a'.repeat(501)}`, found],
    ]) {
      await expectReply(conn, ['HSCAN', key, '0', 'MATCH', pattern], expected)
    }
  })

  test('the limit holds for PUBLISH and PUBSUB CHANNELS too', async () => {
    const within = await connect()
    const beyond = await connect()
    const conn = await connect()
    const id = randomKey()
    const channel = `${id}${'a'.repeat(1001)}`
    const listed = `*1\r\n$${channel.length}\r\n${channel}\r\n`
    const withinLimit = `${id}${'*a'.repeat(1000)}`
    const beyondLimit = `${id}${'*a'.repeat(1001)}`

    await send(within, ['PSUBSCRIBE', withinLimit])
    await expectReply(conn, ['PUBLISH', channel, 'm'], ':1\r\n')
    await send(beyond, ['PSUBSCRIBE', beyondLimit])
    await expectReply(
      conn,
      ['PUBLISH', channel, 'm'],
      limitsNesting ? ':1\r\n' : ':2\r\n',
    )

    // `beyond` may have a pmessage of its own waiting: subscribe elsewhere.
    await send(await connect(), ['SUBSCRIBE', channel])
    await expectReply(conn, ['PUBSUB', 'CHANNELS', withinLimit], listed)
    await expectReply(
      conn,
      ['PUBSUB', 'CHANNELS', beyondLimit],
      limitsNesting ? '*0\r\n' : listed,
    )
  })
})

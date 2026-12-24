import { after, afterEach, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { legacy } from '../profile-wording'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * SHUTDOWN's options and how it closes the connection (#216, #655, #829).
 *
 * The rows that shut down run on the mock only: a real server would be gone
 * for every other suite. They were captured from servers of their own (redis
 * 6.2.14, 7.0.15, 8.0.0 and valkey 9.0.0). The error rows run on both, so each
 * must be an error on every version it is sent to.
 */
const testRunner = new TestRunner()
const valkey9 = activeProfile === 'valkey-9.0'
const mockOnly = { skip: testRunner.backend === 'real' }

const SYNTAX = '-ERR syntax error\r\n'
const NOT_IN_PROGRESS = '-ERR No shutdown in progress.\r\n'
const CLUSTER_ONLY =
  '-ERR SHUTDOWN FAILOVER is only supported in cluster mode.\r\n'

describe(`Raw TCP SHUTDOWN (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
  })

  afterEach(() => {
    for (const connection of connections.splice(0)) {
      connection.close()
    }
  })

  after(async () => {
    await testRunner.cleanup()
  })

  async function connect(): Promise<RawRedisConnection> {
    const connection = await RawRedisConnection.connect('127.0.0.1', port)
    connections.push(connection)
    return connection
  }

  async function expectSilentClose(...commands: string[][]): Promise<void> {
    const conn = await connect()
    conn.write(Buffer.concat(commands.map(args => commandFrame(...args))))
    assert.strictEqual((await conn.readUntilClose()).toString(), '')
  }

  test('illegal options are syntax errors', async () => {
    const conn = await connect()
    await expectReply(conn, ['SHUTDOWN', 'BOGUS'], SYNTAX)
    await expectReply(conn, ['SHUTDOWN', 'SAVE', 'NOSAVE'], SYNTAX)
    await expectReply(conn, ['SHUTDOWN', 'ABORT', 'NOW'], SYNTAX)
    await expectReply(conn, ['SHUTDOWN', 'SAFE', 'ABORT'], SYNTAX)
    await expectReply(conn, ['SHUTDOWN', 'SAFE', 'SAVE', 'NOSAVE'], SYNTAX)
  })

  test('ABORT, repeated or not, is an option from 7.0', async () => {
    const conn = await connect()
    const expected = legacy ? SYNTAX : NOT_IN_PROGRESS
    await expectReply(conn, ['SHUTDOWN', 'ABORT'], expected)
    await expectReply(conn, ['SHUTDOWN', 'ABORT', 'abort'], expected)
  })

  test('6.2 takes one option at most', { skip: !legacy }, async () => {
    const conn = await connect()
    await expectReply(conn, ['SHUTDOWN', 'NOSAVE', 'NOSAVE'], SYNTAX)
    await expectReply(conn, ['SHUTDOWN', 'NOW'], SYNTAX)
    await expectReply(conn, ['SHUTDOWN', 'NOSAVE', 'FORCE'], SYNTAX)
  })

  test(
    'SAFE is a syntax error before Valkey 9.0',
    { skip: valkey9 },
    async () => {
      const conn = await connect()
      await expectReply(conn, ['SHUTDOWN', 'SAFE'], SYNTAX)
      await expectReply(conn, ['SHUTDOWN', 'SAFE', 'NOSAVE'], SYNTAX)
      await expectReply(conn, ['SHUTDOWN', 'NOSAVE', 'SAFE'], SYNTAX)
    },
  )

  test('FAILOVER is an option from Valkey 9.0, for a cluster only', async () => {
    const conn = await connect()
    const expected = valkey9 ? CLUSTER_ONLY : SYNTAX
    await expectReply(conn, ['SHUTDOWN', 'FAILOVER'], expected)
    await expectReply(conn, ['SHUTDOWN', 'failover', 'FAILOVER'], expected)
    await expectReply(conn, ['SHUTDOWN', 'SAFE', 'FAILOVER'], expected)
    await expectReply(conn, ['SHUTDOWN', 'SAVE', 'FAILOVER'], expected)
    await expectReply(conn, ['SHUTDOWN', 'NOSAVE', 'FAILOVER'], expected)
    await expectReply(conn, ['SHUTDOWN', 'NOW', 'FORCE', 'FAILOVER'], expected)
  })

  test('FAILOVER in an illegal combination is a syntax error', async () => {
    const conn = await connect()
    await expectReply(conn, ['SHUTDOWN', 'FAILOVER', 'ABORT'], SYNTAX)
    await expectReply(conn, ['SHUTDOWN', 'ABORT', 'FAILOVER'], SYNTAX)
    await expectReply(conn, ['SHUTDOWN', 'SAVE', 'NOSAVE', 'FAILOVER'], SYNTAX)
    await expectReply(conn, ['SHUTDOWN', 'FAILOVER', 'BOGUS'], SYNTAX)
  })

  test('it closes without a reply', mockOnly, async () => {
    const rows = [
      ['SHUTDOWN'],
      ['SHUTDOWN', 'nosave'],
      ['SHUTDOWN', 'SAVE'],
      ...(legacy
        ? []
        : [
            ['SHUTDOWN', 'NOSAVE', 'NOW', 'FORCE'],
            ['SHUTDOWN', 'NOSAVE', 'NOSAVE'],
          ]),
      ...(valkey9
        ? [
            ['SHUTDOWN', 'SAFE'],
            ['SHUTDOWN', 'SAFE', 'NOW'],
            ['SHUTDOWN', 'SAFE', 'SAVE'],
            ['SHUTDOWN', 'NOSAVE', 'SAFE', 'FORCE'],
          ]
        : []),
    ]
    for (const args of rows) {
      await expectSilentClose(args)
    }
  })

  test(
    'the unsent replies of its batch are lost and the rest never runs',
    mockOnly,
    async () => {
      const key = `shutdown:${randomKey()}`
      await expectSilentClose(
        ['PING'],
        ['SHUTDOWN', 'NOSAVE'],
        ['SET', key, '1'],
      )
      await expectReply(await connect(), ['GET', key], '$-1\r\n')
    },
  )

  test(
    'inside MULTI on 6.2 EXEC closes without a reply and stops there',
    { skip: mockOnly.skip || !legacy },
    async () => {
      const key = `shutdown:${randomKey()}`
      const conn = await connect()
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, ['BGSAVE'], '+QUEUED\r\n')
      await expectReply(conn, ['SHUTDOWN', 'NOSAVE'], '+QUEUED\r\n')
      await expectReply(conn, ['SET', key, '1'], '+QUEUED\r\n')
      conn.write(commandFrame('EXEC'))
      assert.strictEqual((await conn.readUntilClose()).toString(), '')

      const other = await connect()
      await expectReply(other, ['GET', key], '$-1\r\n')
      await expectReply(other, ['BGSAVE'], '+Background saving started\r\n')
    },
  )
})

import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { expectReply, send } from './helpers'
import { RawRedisConnection } from './raw-connection'

/**
 * An EXEC the server refuses before running it answers EXECABORT with the
 * reason and drops the transaction and the watched keys, with or without MULTI
 * (server.c rejectCommand, multi.c execCommandAbort); and the one subscribe
 * command EXEC may not run (#708). Checked against redis-server 6.2.14, 7.0.15,
 * 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'
const allowed = legacy
  ? '(P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT / RESET'
  : '(P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET'
const ABORT = '-EXECABORT Transaction discarded because of: '
const BAD_ARITY = `${ABORT}wrong number of arguments for 'exec' command\r\n`
const NOT_ALLOWED = `${ABORT}Can't execute 'exec': only ${allowed} are allowed in this context\r\n`

describe(`Raw TCP refused EXEC (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  const connections: RawRedisConnection[] = []

  before(async () => {
    port = await testRunner.setupRawStandalone()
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

  /** The next transaction runs although `key`, watched before, changed. */
  async function expectWatchDropped(
    conn: RawRedisConnection,
    key: string,
  ): Promise<void> {
    await send(await connect(), ['SET', key, 'changed'])
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, ['PING'], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], '*1\r\n+PONG\r\n')
  }

  test('EXEC on a subscribed RESP2 connection', async () => {
    const conn = await connect()
    const key = `exec-refused:${randomKey()}`
    await send(conn, ['WATCH', key])
    await send(conn, ['SUBSCRIBE', key])
    await expectReply(conn, ['EXEC'], NOT_ALLOWED)
    // The table arity is checked first, and the connection stays subscribed.
    await expectReply(conn, ['EXEC', 'x'], BAD_ARITY)
    await expectReply(conn, ['EXEC'], NOT_ALLOWED)

    await send(conn, ['UNSUBSCRIBE'])
    await expectWatchDropped(conn, key)
  })

  test('EXEC on a subscribed RESP3 connection is not refused', async () => {
    const conn = await connect()
    await send(conn, ['HELLO', '3'])
    await send(conn, ['SUBSCRIBE', `exec-refused:${randomKey()}`])
    await expectReply(conn, ['EXEC'], '-ERR EXEC without MULTI\r\n')
  })

  test('EXEC with an argument, without MULTI', async () => {
    const conn = await connect()
    const key = `exec-refused:${randomKey()}`
    await send(conn, ['WATCH', key])
    await expectReply(conn, ['EXEC', 'x'], BAD_ARITY)
    await expectWatchDropped(conn, key)
  })

  for (const protocol of ['2', '3']) {
    test(`EXEC does not run SSUBSCRIBE (RESP${protocol})`, async t => {
      if (legacy) return t.skip('no sharded Pub/Sub before 7.0')
      const conn = await connect()
      await send(conn, ['HELLO', protocol])
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, ['SSUBSCRIBE', randomKey()], '+QUEUED\r\n')
      await expectReply(conn, ['PING'], '+QUEUED\r\n')
      await expectReply(
        conn,
        ['EXEC'],
        "*2\r\n-ERR SSUBSCRIBE isn't allowed for a DENY BLOCKING client\r\n+PONG\r\n",
      )
      // Not subscribed: any command still runs.
      await expectReply(conn, ['ECHO', 'hi'], '$2\r\nhi\r\n')
    })
  }
})

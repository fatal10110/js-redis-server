import { after, afterEach, before, beforeEach, describe, test } from 'node:test'
import { STANDALONE_AUTH_PASSWORD, TestRunner } from '../test-config'
import { activeProfile } from '../utils'
import { legacy } from '../profile-wording'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * The errors of the connection handshake on a `requirepass` server (#778):
 * RESET before AUTH, AUTH with too many arguments and a HELLO option that is
 * unknown or incomplete.
 */
const testRunner = new TestRunner()

const OK = '+OK\r\n'
const QUEUED = '+QUEUED\r\n'
const NOAUTH = '-NOAUTH Authentication required.\r\n'
const SYNTAX = '-ERR syntax error\r\n'
const WRONGPASS =
  '-WRONGPASS invalid username-password pair or user is disabled.\r\n'
const BAD_CLIENT_NAME =
  '-ERR Client names cannot contain spaces, newlines or special characters.\r\n'
// 6.2 and 7.0 run the options of HELLO as they read them, 7.2+ once all are
// read (`hello.setname-after-auth`).
const authInline =
  activeProfile === 'redis-6.2' || activeProfile === 'redis-7.0'

function helloOption(option: string): string {
  return `-ERR Syntax error in HELLO option '${option}'\r\n`
}

describe(`Raw TCP AUTH / HELLO / RESET errors (${testRunner.getBackendName()})`, () => {
  let port: number
  let conn: RawRedisConnection

  before(async () => {
    port = await testRunner.setupRawStandaloneAuth()
  })

  beforeEach(async () => {
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  afterEach(() => conn.close())

  after(() => testRunner.cleanup())

  const authenticate = () =>
    expectReply(conn, ['AUTH', STANDALONE_AUTH_PASSWORD], OK)

  test('RESET needs AUTH on 6.2 only', async () => {
    // redis@6.2.14:src/server.c:1105 has no `no-auth` flag on RESET.
    const reply = legacy ? NOAUTH : '+RESET\r\n'
    await expectReply(conn, ['RESET'], reply)

    // RESET deauthenticates, so a second one is back to the first case.
    await authenticate()
    await expectReply(conn, ['RESET'], '+RESET\r\n')
    await expectReply(conn, ['RESET'], reply)
    await expectReply(conn, ['PING'], NOAUTH)
  })

  test('AUTH with more than two arguments is a syntax error', async () => {
    await expectReply(conn, ['AUTH', 'a', 'b', 'c'], SYNTAX)
    await expectReply(
      conn,
      ['AUTH', 'default', STANDALONE_AUTH_PASSWORD, 'c', 'd'],
      SYNTAX,
    )
    await expectReply(conn, ['PING'], NOAUTH)

    await authenticate()
    await expectReply(conn, ['AUTH', 'a', 'b', 'c'], SYNTAX)
    await expectReply(
      conn,
      ['AUTH'],
      "-ERR wrong number of arguments for 'auth' command\r\n",
    )
  })

  for (const [args, option] of [
    [['2', 'BoGuS'], 'BoGuS'],
    [['3', 'BoGuS'], 'BoGuS'],
    [['2', 'SETNAME', 'good', 'BOGUS'], 'BOGUS'],
    [['2', 'BOGUS', 'SETNAME', 'a b'], 'BOGUS'],
    [['2', 'AUTH'], 'AUTH'],
    [['2', 'aUtH', 'a'], 'aUtH'],
    [['2', 'SetName'], 'SetName'],
    [['2', ''], ''],
    // `%s` of addReplyErrorFormat: cut at a NUL, CR and LF as spaces.
    [['2', 'ab\0cd'], 'ab'],
    [['2', 'a b\r\nc'], 'a b  c'],
  ] as const) {
    test(`HELLO names the bad option: ${JSON.stringify(args)}`, async () => {
      await expectReply(conn, ['HELLO', ...args], helloOption(option))
      await expectReply(conn, ['PING'], NOAUTH)
    })
  }

  test('HELLO echoes the bytes of an option that is not UTF-8', async () => {
    await expectReply(
      conn,
      ['HELLO', '2', Buffer.from('\xff\x01z', 'latin1')],
      Buffer.from(helloOption('\xff\x01z'), 'latin1'),
    )
  })

  test('HELLO answers what it reads before the bad option first', async () => {
    await expectReply(
      conn,
      ['HELLO', 'BOGUS'],
      '-ERR Protocol version is not an integer or out of range\r\n',
    )
    await expectReply(
      conn,
      ['HELLO', '4', 'BOGUS'],
      '-NOPROTO unsupported protocol version\r\n',
    )
    await expectReply(
      conn,
      ['HELLO', '2', 'SETNAME', 'a b', 'BOGUS'],
      BAD_CLIENT_NAME,
    )
    for (const option of ['SETNAME', 'BOGUS']) {
      await expectReply(
        conn,
        ['HELLO', '2', 'AUTH', 'default', 'wrong', option],
        authInline ? WRONGPASS : helloOption(option),
      )
    }
  })

  test('a bad HELLO option after a good AUTH', async () => {
    await expectReply(
      conn,
      ['HELLO', '3', 'AUTH', 'default', STANDALONE_AUTH_PASSWORD, 'nope'],
      helloOption('nope'),
    )
    // 6.2 and 7.0 have run the AUTH by then.
    await expectReply(conn, ['PING'], authInline ? '+PONG\r\n' : NOAUTH)
  })

  test('AUTH and HELLO fail at EXEC, not when they are queued', async () => {
    await authenticate()
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['AUTH', 'a', 'b', 'c'], QUEUED)
    await expectReply(conn, ['HELLO', '2', 'BoGuS'], QUEUED)
    await expectReply(conn, ['EXEC'], `*2\r\n${SYNTAX}${helloOption('BoGuS')}`)
  })
})

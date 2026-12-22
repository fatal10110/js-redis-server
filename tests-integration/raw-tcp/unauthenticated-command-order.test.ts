import { after, afterEach, before, beforeEach, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile } from '../utils'
import { legacy, unknownSubcommand } from '../profile-wording'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * What answers a command of a client that has not authenticated on a
 * `requirepass` server: Valkey 9.0 checks AUTH before the command lookup and
 * its arity (valkey@9.0.0:src/server.c:4218-4239), the other versions after
 * them (redis@7.0.15:src/server.c:3709-3760). A refused EXEC is an aborted
 * transaction everywhere (`rejectCommand`, #649).
 */
const testRunner = new TestRunner()

const NOAUTH = '-NOAUTH Authentication required.\r\n'
const EXEC_NOAUTH =
  '-EXECABORT Transaction discarded because of: NOAUTH Authentication required.\r\n'
const authFirst = activeProfile === 'valkey-9.0'

/** The reply of a refused lookup, which only Valkey 9.0 hides. */
function lookupError(reply: string): string {
  return authFirst ? NOAUTH : reply
}

function arity(name: string): string {
  return `-ERR wrong number of arguments for '${name}' command\r\n`
}

describe(`Raw TCP commands before AUTH (${testRunner.getBackendName()})`, () => {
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

  test('an unknown command', async () => {
    const name = legacy ? '`FOO`' : "'FOO'"
    await expectReply(
      conn,
      ['FOO'],
      lookupError(
        `-ERR unknown command ${name}, with args beginning with: \r\n`,
      ),
    )
  })

  for (const [args, name] of [
    [['GET'], 'get'],
    [['MULTI', 'x'], 'multi'],
    [['CLUSTER'], 'cluster'],
    [['EVAL', 'x'], 'eval'],
    [['WATCH'], 'watch'],
  ] as const) {
    test(`the wrong number of arguments: ${args.join(' ')}`, async () => {
      await expectReply(conn, [...args], lookupError(arity(name)))
    })
  }

  test('an unknown subcommand', async () => {
    // 6.2 has no subcommand lookup: CLUSTER itself would refuse it.
    await expectReply(
      conn,
      ['CLUSTER', 'FOO'],
      legacy
        ? NOAUTH
        : lookupError(`-${unknownSubcommand('CLUSTER', 'FOO')}\r\n`),
    )
  })

  test('a command that passes the lookup', async () => {
    for (const args of [
      ['GET', 'a'],
      ['MULTI'],
      ['DISCARD'],
      ['PING'],
      ['CLIENT', 'SETNAME', 'x'],
      ['COMMAND', 'COUNT'],
      // The command's own argument check comes after AUTH.
      ['EVAL', 'return 1', 'x'],
    ]) {
      await expectReply(conn, args, NOAUTH)
    }
  })

  test('the commands AUTH is not needed for keep their own errors', async () => {
    await expectReply(conn, ['AUTH'], arity('auth'))
    await expectReply(conn, ['RESET', 'x'], arity('reset'))
    await expectReply(
      conn,
      ['AUTH', 'wrong'],
      '-WRONGPASS invalid username-password pair or user is disabled.\r\n',
    )
  })

  test('EXEC is refused as an aborted transaction', async () => {
    await expectReply(conn, ['EXEC'], EXEC_NOAUTH)
    await expectReply(
      conn,
      ['EXEC', 'x'],
      authFirst
        ? EXEC_NOAUTH
        : "-EXECABORT Transaction discarded because of: wrong number of arguments for 'exec' command\r\n",
    )
  })
})

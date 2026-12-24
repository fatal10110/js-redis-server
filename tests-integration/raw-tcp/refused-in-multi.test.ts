import { after, afterEach, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { expectReply, send } from './helpers'
import { RawRedisConnection } from './raw-connection'

/**
 * The commands MULTI does not queue (DISCARD, WATCH, MULTI, RESET), sent in a
 * transaction (#938). One refused before it runs aborts the transaction like
 * any refused command: `rejectCommand` calls `flagTransaction` whatever the
 * command (redis@7.2.4:src/server.c:3700-3710). An error such a command raises
 * itself does not.
 */
const testRunner = new TestRunner()

const valkey = activeProfile.startsWith('valkey')
const OK = '+OK\r\n'
const QUEUED = '+QUEUED\r\n'
const NIL = '$-1\r\n'
const ABORTED =
  '-EXECABORT Transaction discarded because of previous errors.\r\n'

/** Valkey 8.0+ refuses MULTI and WATCH in a transaction for any user. */
function notAllowedInMulti(command: string): string {
  return activeProfile === 'valkey-8.0'
    ? '-ERR Command not allowed inside a transaction\r\n'
    : `-ERR Command '${command}' not allowed inside a transaction\r\n`
}

function noPerm(user: string, command: string): string {
  switch (activeProfile) {
    case 'redis-6.2':
      return `-NOPERM this user has no permissions to run the '${command}' command or its subcommand\r\n`
    case 'redis-7.0':
      return `-NOPERM this user has no permissions to run the '${command}' command\r\n`
    default:
      return `-NOPERM User ${user} has no permissions to run the '${command}' command\r\n`
  }
}

describe(`control commands refused in MULTI (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let port: number
  let admin: RawRedisConnection
  let connection: RawRedisConnection
  let user: string

  before(async () => {
    port = await testRunner.setupRawStandalone()
    admin = await RawRedisConnection.connect('127.0.0.1', port)
  })

  afterEach(async () => {
    connection.close()
    await send(admin, ['ACL', 'DELUSER', user])
  })

  after(async () => {
    admin?.close()
    await testRunner.cleanup()
  })

  /** Log in as a new user who may run everything. */
  async function login(): Promise<void> {
    user = `user-${randomKey()}`
    await expectReply(
      admin,
      ['ACL', 'SETUSER', user, 'on', 'nopass', '~*', '&*', '+@all'],
      OK,
    )
    connection = await RawRedisConnection.connect('127.0.0.1', port)
    await expectReply(connection, ['AUTH', user, 'any'], OK)
  }

  const refused: { command: string[]; noMulti?: boolean }[] = [
    { command: ['DISCARD'] },
    { command: ['WATCH', 'k'], noMulti: valkey },
    { command: ['MULTI'], noMulti: valkey },
    // From 7.0 RESET runs whatever the user's rules are.
    ...(activeProfile === 'redis-6.2' ? [{ command: ['RESET'] }] : []),
  ]

  for (const { command, noMulti } of refused) {
    const name = command[0].toLowerCase()

    test(`a refused ${command[0]} aborts the transaction`, async () => {
      await login()
      const key = randomKey()
      await expectReply(connection, ['MULTI'], OK)
      await expectReply(connection, ['SET', key, '1'], QUEUED)
      // Taken away only now: the user needs MULTI to get here.
      await expectReply(admin, ['ACL', 'SETUSER', user, `-${name}`], OK)
      await expectReply(
        connection,
        command,
        noMulti ? notAllowedInMulti(name) : noPerm(user, name),
      )
      await expectReply(connection, ['SET', key, '2'], QUEUED)
      await expectReply(connection, ['EXEC'], ABORTED)
      await expectReply(connection, ['GET', key], NIL)
    })
  }

  test('a refused DISCARD outside MULTI leaves the next transaction alone', async () => {
    await login()
    await expectReply(admin, ['ACL', 'SETUSER', user, '-discard'], OK)
    await expectReply(connection, ['DISCARD'], noPerm(user, 'discard'))
    await expectReply(connection, ['MULTI'], OK)
    await expectReply(connection, ['SET', randomKey(), '1'], QUEUED)
    await expectReply(connection, ['EXEC'], '*1\r\n+OK\r\n')
  })

  for (const [command, error] of [
    [['WATCH', 'k'], '-ERR WATCH inside MULTI is not allowed\r\n'],
    [['MULTI'], '-ERR MULTI calls can not be nested\r\n'],
  ] as const) {
    test(`${command[0]}'s own error in MULTI ${valkey ? 'is a refusal' : 'does not abort the transaction'}`, async () => {
      await login()
      await expectReply(connection, ['MULTI'], OK)
      await expectReply(
        connection,
        [...command],
        valkey ? notAllowedInMulti(command[0].toLowerCase()) : error,
      )
      await expectReply(connection, ['SET', randomKey(), '1'], QUEUED)
      await expectReply(
        connection,
        ['EXEC'],
        valkey ? ABORTED : '*1\r\n+OK\r\n',
      )
    })
  }
})

import { after, before, describe, test, type TestContext } from 'node:test'

import {
  createRedisServer,
  type CompatibilitySpec,
  type RedisServerHandle,
} from '../../src'
import { legacy } from '../profile-wording'
import { TestRunner } from '../test-config'
import { activeProfile } from '../utils'
import { expectReply, send } from '../raw-tcp/helpers'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { DEBUG_HELP } from './debug-help-fixture'

/**
 * DEBUG HELP (#832), byte for byte per profile. The expected lines are the real
 * servers' own (debug-help-fixture.ts). From 7.0 on a real server has to be
 * started with `enable-debug-command yes`; on any other the tests skip.
 */
const testRunner = new TestRunner()
const isMock = (process.env.TEST_BACKEND ?? 'mock') === 'mock'
const lines = DEBUG_HELP[activeProfile]
const HELP = `*${lines.length}\r\n${lines.map(line => `+${line}\r\n`).join('')}`

describe(`DEBUG HELP (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let conn: RawRedisConnection
  let mock: RedisServerHandle | undefined
  let allowed: boolean

  before(async () => {
    let port: number
    if (isMock) {
      mock = await createRedisServer({
        enableDebugCommand: 'yes',
        compatibility: activeProfile as CompatibilitySpec,
      })
      port = mock.port
    } else {
      port = await testRunner.setupRawStandalone()
    }
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    conn.write('CONFIG GET enable-debug-command\r\n')
    const reply = (await conn.readRawFrame()).toString()
    allowed = legacy || reply.includes('\r\nyes\r\n')
  })

  after(async () => {
    conn?.close()
    await mock?.close()
    await testRunner.cleanup()
  })

  function skips(t: TestContext): boolean {
    if (!allowed) t.skip('needs a server with enable-debug-command yes')
    return !allowed
  }

  test('answers the help text of the version', async t => {
    if (skips(t)) return
    await expectReply(conn, ['DEBUG', 'HELP'], HELP)
    await expectReply(conn, ['debug', 'help'], HELP)
  })

  test('takes no argument', async t => {
    if (skips(t)) return
    await expectReply(
      conn,
      ['DEBUG', 'HELP', 'x'],
      `-ERR ${legacy ? 'Unknown' : 'unknown'} subcommand or wrong number of arguments for 'HELP'. Try DEBUG HELP.\r\n`,
    )
  })

  test('answers the same in MULTI and on RESP3', async t => {
    if (skips(t)) return
    await send(conn, ['MULTI'])
    await expectReply(conn, ['DEBUG', 'HELP'], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*1\r\n${HELP}`)

    await send(conn, ['HELLO', '3'])
    await expectReply(conn, ['DEBUG', 'HELP'], HELP)
    await send(conn, ['HELLO', '2'])
  })
})

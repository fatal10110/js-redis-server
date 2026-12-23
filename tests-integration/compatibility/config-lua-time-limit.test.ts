import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile } from '../utils'
import { expectReply } from '../raw-tcp/helpers'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * CONFIG GET / SET of `lua-time-limit`, which Redis 7.0 renamed to
 * `busy-reply-threshold` keeping the old name as an alias, and a script that
 * runs long enough to need a budget (#725, #698). The real containers are
 * shared and keep CONFIG state: every test ends at the default.
 */
const testRunner = new TestRunner()
const v7 = activeProfile !== 'redis-6.2'
const OK = '+OK\r\n'

function pair(name: string, value: string): string {
  return `*2\r\n$${name.length}\r\n${name}\r\n$${value.length}\r\n${value}\r\n`
}

function failed(name: string, value: string, detail: string): string {
  return v7
    ? `-ERR CONFIG SET failed (possibly related to argument '${name}') - ${detail}\r\n`
    : `-ERR Invalid argument '${value}' for CONFIG SET '${name}' - ${detail}\r\n`
}

describe(`CONFIG lua-time-limit (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let connection: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection.close()
    await testRunner.cleanup()
  })

  const expectGet = (name: string, expected: string) =>
    expectReply(connection, ['CONFIG', 'GET', name], expected)
  const expectSet = (name: string, value: string, expected: string) =>
    expectReply(connection, ['CONFIG', 'SET', name, value], expected)

  test('CONFIG GET knows the names of the profile', async () => {
    await expectGet('lua-time-limit', pair('lua-time-limit', '5000'))
    await expectGet(
      'busy-reply-threshold',
      v7 ? pair('busy-reply-threshold', '5000') : '*0\r\n',
    )
  })

  test('CONFIG SET changes the one value both names have', async () => {
    try {
      await expectSet('lua-time-limit', '100', OK)
      await expectGet('lua-time-limit', pair('lua-time-limit', '100'))
      if (v7) {
        await expectGet(
          'busy-reply-threshold',
          pair('busy-reply-threshold', '100'),
        )
        await expectSet('busy-reply-threshold', '0', OK)
        await expectGet('lua-time-limit', pair('lua-time-limit', '0'))
      } else {
        await expectSet(
          'busy-reply-threshold',
          '0',
          '-ERR Unsupported CONFIG parameter: busy-reply-threshold\r\n',
        )
      }
    } finally {
      await expectSet('lua-time-limit', '5000', OK)
    }
  })

  test('CONFIG SET validates it', async () => {
    const range = 'argument must be between 0 and 9223372036854775807 inclusive'
    const integer = "argument couldn't be parsed into an integer"
    const names = v7
      ? ['lua-time-limit', 'busy-reply-threshold']
      : ['lua-time-limit']
    for (const name of names) {
      await expectSet(name, '-1', failed(name, '-1', range))
      await expectSet(name, 'abc', failed(name, 'abc', integer))
      await expectSet(name, '1mb', failed(name, '1mb', integer))
    }
    await expectGet('lua-time-limit', pair('lua-time-limit', '5000'))
  })

  test('a loop of ten million rounds runs to its end', async () => {
    await expectReply(
      connection,
      ['EVAL', 'local t=0 for i=1,10000000 do t=t+i end return t', '0'],
      ':50000005000000\r\n',
    )
  })
})

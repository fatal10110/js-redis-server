import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * `cluster-slot-migration-log-max-len`, the length of CLUSTER
 * GETSLOTMIGRATIONS' log (#845). Probed on redis-server 6.2.14, 7.0.15, 7.2.4,
 * 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0. What it does to the log needs a
 * cluster: tests/cluster-migrateslots.test.ts.
 */
const testRunner = new TestRunner()
const NAME = 'cluster-slot-migration-log-max-len'

describe(`CONFIG ${NAME} (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let connection: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection?.close()
    await testRunner.cleanup()
  })

  const known = activeProfile === 'valkey-9.0'
  const unknown =
    activeProfile === 'redis-6.2'
      ? `-ERR Unsupported CONFIG parameter: ${NAME}\r\n`
      : `-ERR Unknown option or number of arguments for CONFIG SET - '${NAME}'\r\n`
  const failed = (detail: string) =>
    `-ERR CONFIG SET failed (possibly related to argument '${NAME}') - ${detail}\r\n`

  test('exists from Valkey 9.0', async () => {
    await expectReply(
      connection,
      ['CONFIG', 'GET', NAME],
      known ? `*2\r\n$${NAME.length}\r\n${NAME}\r\n$4\r\n1000\r\n` : '*0\r\n',
    )
    for (const [value, reply] of [
      ['1000', '+OK\r\n'],
      [
        '-1',
        failed('argument must be between 0 and 9223372036854775807 inclusive'),
      ],
      ['x', failed("argument couldn't be parsed into an integer")],
    ]) {
      await expectReply(
        connection,
        ['CONFIG', 'SET', NAME, value],
        known ? reply : unknown,
      )
    }
  })
})

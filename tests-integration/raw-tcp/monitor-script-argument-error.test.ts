import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

const testRunner = new TestRunner()

describe(`Raw TCP MONITOR of a script (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let monitor: RawRedisConnection
  let client: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    monitor = await RawRedisConnection.connect('127.0.0.1', port)
    client = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    monitor.close()
    client.close()
    await testRunner.cleanup()
  })

  // Such a command is called, so it is fed to MONITOR and counted by INFO
  // (#725). Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
  // valkey-server 8.0.0, 9.0.0.
  test('a call that fails its own argument check is shown', async () => {
    const key = randomKey()
    monitor.write(commandFrame('MONITOR'))
    assert.strictEqual((await monitor.readRawFrame()).toString(), '+OK\r\n')
    const script = "return redis.pcall('set', KEYS[1], '1', 'foo')"
    client.write(commandFrame('EVAL', script, '1', key))
    assert.strictEqual(
      (await client.readRawFrame()).toString(),
      '-ERR syntax error\r\n',
    )

    // Other clients' lines come in between on a shared server.
    client.write(commandFrame('ECHO', `${key}:end`))
    let seen = ''
    while (!seen.includes(`${key}:end`)) {
      seen += (await monitor.readRawFrame()).toString()
    }
    assert.ok(seen.includes(`lua] "set" "${key}" "1" "foo"\r\n`), seen)
  })
})

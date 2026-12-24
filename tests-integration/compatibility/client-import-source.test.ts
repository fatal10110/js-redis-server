import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

// #923. CLIENT IMPORT-SOURCE (Valkey 8.1+) with `import-mode no`, the default.
// Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server
// 8.0.0, 9.0.0.

const testRunner = new TestRunner()
const NOT_IMPORTING = '-ERR Server is not in import mode\r\n'
const UNKNOWN =
  activeProfile === 'redis-6.2'
    ? "-ERR Unknown subcommand or wrong number of arguments for 'IMPORT-SOURCE'. Try CLIENT HELP.\r\n"
    : "-ERR unknown subcommand 'IMPORT-SOURCE'. Try CLIENT HELP.\r\n"

const suite = `CLIENT IMPORT-SOURCE (${testRunner.getBackendName()}, ${activeProfile})`
describe(suite, () => {
  let connection: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection.close()
    await testRunner.cleanup()
  })

  async function send(...args: string[]): Promise<string> {
    connection.write(commandFrame(...args))
    return (await connection.readRawFrame()).toString()
  }

  test('is refused outside import mode', async () => {
    if (activeProfile !== 'valkey-9.0') {
      for (const args of [['ON'], ['OFF'], []]) {
        assert.strictEqual(
          await send('CLIENT', 'IMPORT-SOURCE', ...args),
          UNKNOWN,
        )
      }
      return
    }

    // The mode is checked before the argument, and OFF is always taken.
    for (const arg of ['ON', 'on', 'maybe', '', 'ON\0x', '\0OFF']) {
      assert.strictEqual(
        await send('CLIENT', 'IMPORT-SOURCE', arg),
        NOT_IMPORTING,
      )
    }
    // The argument ends at a NUL.
    for (const arg of ['OFF', 'off', 'OFF\0x']) {
      assert.strictEqual(await send('CLIENT', 'IMPORT-SOURCE', arg), '+OK\r\n')
    }
    for (const args of [[], ['ON', 'x']]) {
      assert.strictEqual(
        await send('CLIENT', 'import-source', ...args),
        "-ERR wrong number of arguments for 'client|import-source' command\r\n",
      )
    }

    assert.strictEqual(await send('MULTI'), '+OK\r\n')
    assert.strictEqual(
      await send('CLIENT', 'IMPORT-SOURCE', 'ON'),
      '+QUEUED\r\n',
    )
    assert.strictEqual(await send('EXEC'), `*1\r\n${NOT_IMPORTING}`)
  })
})

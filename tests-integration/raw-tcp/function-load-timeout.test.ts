import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * FUNCTION LOAD stops a library whose top-level code never finishes (#754).
 * Byte for byte against redis-server 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0, which stop it after 500 ms.
 *
 * Function names are server-wide and the real backend is never flushed, so
 * every name carries this run's tag, and every library is deleted again.
 */
const testRunner = new TestRunner()
const RUN = randomKey().replace(/[^A-Za-z0-9]/g, '')
const LIB = `loop_${RUN}`
const FN = `loopfn_${RUN}`

const LOOP = 'while true do end'
const TIMEOUT =
  '-ERR Error registering functions: ERR FUNCTION LOAD timeout\r\n'

describe(
  `FUNCTION LOAD timeout (${testRunner.getBackendName()}, ${activeProfile})`,
  { skip: activeProfile === 'redis-6.2' && 'functions are 7.0+' },
  () => {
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
      return (await connection.readRawFrame()).toString('binary')
    }

    const library = (body: string) => `#!lua name=${LIB}\n${body}`
    const register = (value: number) =>
      `redis.register_function('${FN}', function() return ${value} end)`

    test('a library that never finishes is refused and not loaded', async () => {
      for (const body of [LOOP, `${register(1)}\n${LOOP}`]) {
        assert.strictEqual(
          await send('FUNCTION', 'LOAD', library(body)),
          TIMEOUT,
          body,
        )
        assert.strictEqual(await send('PING'), '+PONG\r\n')
        assert.strictEqual(
          await send('FCALL', FN, '0'),
          '-ERR Function not found\r\n',
        )
      }
    })

    test('REPLACE keeps the library it would replace', async () => {
      assert.strictEqual(
        await send('FUNCTION', 'LOAD', library(register(1))),
        `$${LIB.length}\r\n${LIB}\r\n`,
      )
      try {
        assert.strictEqual(
          await send(
            'FUNCTION',
            'LOAD',
            'REPLACE',
            library(`${register(2)}\n${LOOP}`),
          ),
          TIMEOUT,
        )
        assert.strictEqual(await send('FCALL', FN, '0'), ':1\r\n')
      } finally {
        await send('FUNCTION', 'DELETE', LIB)
      }
    })

    test('EXEC answers it for a queued FUNCTION LOAD', async () => {
      assert.strictEqual(await send('MULTI'), '+OK\r\n')
      assert.strictEqual(
        await send('FUNCTION', 'LOAD', library(LOOP)),
        '+QUEUED\r\n',
      )
      assert.strictEqual(await send('EXEC'), `*1\r\n${TIMEOUT}`)
    })
  },
)

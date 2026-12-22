import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { commandFrame, randomKey } from '../utils'
import { legacy, scriptSha } from '../profile-wording'
import { RawRedisConnection } from './raw-connection'

/**
 * NOGROUP names the key and the group with the bytes the client sent, as
 * `addReplyErrorFormat("... '%s' ...")` does: not decoded as UTF-8, cut at a
 * NUL, CR and LF turned into spaces (#717).
 */
const testRunner = new TestRunner()

describe(`NOGROUP bytes (${testRunner.getBackendName()})`, () => {
  let connection: RawRedisConnection
  const stream = randomKey()
  /** A stream whose name is not UTF-8. */
  const rawStream = Buffer.concat([Buffer.from(randomKey()), bytes('\xfe')])

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
    await send('XADD', stream, '1-1', 'f', 'v')
    await send('XADD', rawStream, '1-1', 'f', 'v')
  })

  after(async () => {
    await send('DEL', stream, rawStream)
    connection.close()
    await testRunner.cleanup()
  })

  function bytes(text: string): Buffer {
    return Buffer.from(text, 'latin1')
  }

  async function send(...args: (string | Buffer)[]): Promise<string> {
    connection.write(commandFrame(...args))
    return (await connection.readRawFrame()).toString('latin1')
  }

  for (const [sent, echoed] of [
    ['no\xff', 'no\xff'],
    ['no\xff\r\nx', 'no\xff  x'],
    ['no\xff\0x', 'no\xff'],
    ['no\u00e9', 'no\u00e9'],
  ]) {
    test(`a group named ${JSON.stringify(sent)}`, async () => {
      const group = bytes(sent)
      const noKeyOrGroup = `-NOGROUP No such key '${stream}' or consumer group '${echoed}'`
      const noGroup = `-NOGROUP No such consumer group '${echoed}' for key name '${stream}'\r\n`

      assert.strictEqual(
        await send('XREADGROUP', 'GROUP', group, 'c', 'STREAMS', stream, '>'),
        `${noKeyOrGroup} in XREADGROUP with GROUP option\r\n`,
      )
      for (const command of [
        ['XPENDING', stream, group],
        ['XCLAIM', stream, group, 'c', '0', '1-1'],
        ['XAUTOCLAIM', stream, group, 'c', '0', '0'],
      ]) {
        assert.strictEqual(await send(...command), `${noKeyOrGroup}\r\n`)
      }
      for (const command of [
        ['XGROUP', 'SETID', stream, group, '0'],
        ['XGROUP', 'CREATECONSUMER', stream, group, 'c'],
        ['XGROUP', 'DELCONSUMER', stream, group, 'c'],
        ['XINFO', 'CONSUMERS', stream, group],
      ]) {
        assert.strictEqual(await send(...command), noGroup)
      }
    })
  }

  test('a key that is not UTF-8', async () => {
    const key = rawStream.toString('latin1')
    assert.strictEqual(
      await send('XPENDING', rawStream, bytes('g\xff')),
      `-NOGROUP No such key '${key}' or consumer group 'g\xff'\r\n`,
    )
    assert.strictEqual(
      await send('XINFO', 'CONSUMERS', rawStream, bytes('g\xff')),
      `-NOGROUP No such consumer group 'g\xff' for key name '${key}'\r\n`,
    )
  })

  test('from a script', async () => {
    const message = `NOGROUP No such key '${stream}' or consumer group 'n\xff'`
    const script = (call: string) =>
      `return redis.${call}('XPENDING', KEYS[1], ARGV[1])`
    assert.strictEqual(
      await send('EVAL', script('pcall'), '1', stream, bytes('n\xff')),
      `-${message}\r\n`,
    )
    const sha = scriptSha(script('call'))
    assert.strictEqual(
      await send('EVAL', script('call'), '1', stream, bytes('n\xff')),
      legacy
        ? `-ERR Error running script (call to f_${sha}): @user_script:1: ${message}\r\n`
        : `-${message} script: ${sha}, on @user_script:1.\r\n`,
    )
  })
})

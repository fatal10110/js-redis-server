import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { expectReply, expectReplyPrefix } from '../raw-tcp/helpers'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'

/**
 * Vector sets are in Redis 8.0 only (#347); probed on redis-server 6.2.14,
 * 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0. What the commands
 * do there is in raw-tcp/vector-set.test.ts, vsim.test.ts, vlinks.test.ts and
 * vismember.test.ts.
 */
const testRunner = new TestRunner()
const supported = activeProfile === 'redis-8.0'

const NAMES = [
  ...['vadd', 'vrem', 'vcard', 'vdim', 'vemb', 'vgetattr', 'vsetattr'],
  ...['vrandmember', 'vinfo', 'vsim', 'vlinks', 'vismember'],
]

/** A real server's DUMP of a set with one element, [1, 2, 3, 4] REDUCEd to 3. */
const PAYLOAD = Buffer.from(
  '\x07\x81\xbd\xe7-\xa2\xbb\x1e\xb4\x00\x02\x03\x02\x01\x02P\x01\x02\x01' +
    '\x02\x04\x05\xc3\x160\x04\x00\x00\x00?\x00\xe0\t\x03\x00\xbf\xa0\x13' +
    '\xc0\x07@# \x0b\x01\x00\xbf\x05\x01a\x05\x03\x7f\xe7\xcd\x02\x05\x02' +
    '\x01\x02\x00\x02\x00\x02 \x02\x81?i\xb1\xe8@\xafEo\x00\x0c\x00r\x12' +
    '\xd0\x10I@f\xb1',
  'latin1',
)

describe(`vector set support (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  for (const name of NAMES) {
    test(`${name} is ${supported ? 'known' : 'unknown'}`, async () => {
      const upper = name.toUpperCase()
      await expectReplyPrefix(
        conn,
        [name],
        supported
          ? `-ERR wrong number of arguments for '${upper}' command\r\n`
          : activeProfile === 'redis-6.2'
            ? `-ERR unknown command \`${name}\``
            : `-ERR unknown command '${name}'`,
      )
    })
  }

  test('COMMAND INFO', async () => {
    conn.write(commandFrame('COMMAND', 'INFO', 'vadd'))
    const reply = (await conn.readRawFrame()).toString()
    if (supported) assert.match(reply, /^\*1\r\n\*10\r\n\$4\r\nVADD\r\n/)
    else assert.match(reply, /^\*1\r\n(\*-1|\$-1)\r\n$/)
  })

  test('RESTORE takes a vector set only where the type exists', async () => {
    const key = `vset:${randomKey()}`
    conn.write(commandFrame('RESTORE', key, '0', PAYLOAD))
    const reply = (await conn.readRawFrame()).toString()
    assert.strictEqual(reply.startsWith('+OK'), supported, reply)
    await expectReply(
      conn,
      ['TYPE', key],
      supported ? '+vectorset\r\n' : '+none\r\n',
    )
  })
})

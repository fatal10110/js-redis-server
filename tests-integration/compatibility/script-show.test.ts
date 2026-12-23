import { after, before, describe, test } from 'node:test'
import { createHash } from 'node:crypto'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { expectReply } from '../raw-tcp/helpers'

/**
 * SCRIPT SHOW, new in Valkey 8.0, byte for byte per profile (#644): the cached
 * script on Valkey, an unknown subcommand on Redis. Every expectation follows
 * `REDIS_COMPAT`, so the suite also runs against a real server of the matching
 * version. Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0
 * and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'
const valkey = profile.startsWith('valkey-')

const sha1 = (script: string) => createHash('sha1').update(script).digest('hex')
const bulk = (value: string) => `$${Buffer.byteLength(value)}\r\n${value}\r\n`

const NO_SCRIPT = '-NOSCRIPT No matching script.\r\n'
const EXEC_ABORT =
  '-EXECABORT Transaction discarded because of previous errors.\r\n'

/** What a server without SCRIPT SHOW answers, echoing the name as sent. */
const unknownSubcommand = (name: string) =>
  legacy
    ? `-ERR Unknown subcommand or wrong number of arguments for '${name}'. Try SCRIPT HELP.\r\n`
    : `-ERR unknown subcommand '${name}'. Try SCRIPT HELP.\r\n`

const ARITY_ERROR = valkey
  ? "-ERR wrong number of arguments for 'script|show' command\r\n"
  : unknownSubcommand('SHOW')

/** A script no other run has cached. */
const uniqueScript = () => `return '${randomKey()}'`

describe(`SCRIPT SHOW (${testRunner.getBackendName()}, ${profile})`, () => {
  let port: number
  let connection: RawRedisConnection

  before(async () => {
    port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection.close()
    await testRunner.cleanup()
  })

  test('replies the script SCRIPT LOAD cached', async () => {
    const script = uniqueScript()
    const sha = sha1(script)
    await expectReply(connection, ['SCRIPT', 'LOAD', script], bulk(sha))
    await expectReply(
      connection,
      ['SCRIPT', 'SHOW', sha],
      valkey ? bulk(script) : unknownSubcommand('SHOW'),
    )
    await expectReply(
      connection,
      ['script', 'Show', sha.toUpperCase()],
      valkey ? bulk(script) : unknownSubcommand('Show'),
    )
  })

  test('replies the script EVAL cached', async () => {
    const value = randomKey()
    const script = `return '${value}'`
    await expectReply(connection, ['EVAL', script, '0'], bulk(value))
    await expectReply(
      connection,
      ['SCRIPT', 'SHOW', sha1(script)],
      valkey ? bulk(script) : unknownSubcommand('SHOW'),
    )
  })

  test(
    'replies the shebang line too',
    { skip: legacy && 'no shebang before 7.0' },
    async () => {
      const script = `#!lua flags=no-writes\n${uniqueScript()}`
      const sha = sha1(script)
      await expectReply(connection, ['SCRIPT', 'LOAD', script], bulk(sha))
      await expectReply(
        connection,
        ['SCRIPT', 'SHOW', sha],
        valkey ? bulk(script) : unknownSubcommand('SHOW'),
      )
    },
  )

  test('refuses a sha that is not cached', async () => {
    const miss = valkey ? NO_SCRIPT : unknownSubcommand('SHOW')
    for (const sha of [sha1(uniqueScript()), 'zz', '']) {
      await expectReply(connection, ['SCRIPT', 'SHOW', sha], miss)
    }
  })

  test('checks its argument count', async () => {
    await expectReply(connection, ['SCRIPT', 'SHOW'], ARITY_ERROR)
    await expectReply(
      connection,
      ['SCRIPT', 'SHOW', sha1(uniqueScript()), 'x'],
      ARITY_ERROR,
    )
  })

  test('in MULTI', async () => {
    const script = uniqueScript()
    const sha = sha1(script)
    await expectReply(connection, ['SCRIPT', 'LOAD', script], bulk(sha))

    // 6.2 has no subcommand lookup: it queues SHOW and refuses it at EXEC.
    await expectReply(connection, ['MULTI'], '+OK\r\n')
    await expectReply(
      connection,
      ['SCRIPT', 'SHOW', sha],
      valkey || legacy ? '+QUEUED\r\n' : unknownSubcommand('SHOW'),
    )
    const refused = legacy ? `*1\r\n${unknownSubcommand('SHOW')}` : EXEC_ABORT
    await expectReply(
      connection,
      ['EXEC'],
      valkey ? `*1\r\n${bulk(script)}` : refused,
    )

    await expectReply(connection, ['MULTI'], '+OK\r\n')
    await expectReply(
      connection,
      ['SCRIPT', 'SHOW'],
      legacy ? '+QUEUED\r\n' : ARITY_ERROR,
    )
    await expectReply(connection, ['EXEC'], refused)
  })

  for (const protocol of [2, 3] as const) {
    test(`COMMAND INFO script|show (RESP${protocol})`, async () => {
      const conn = await RawRedisConnection.connect('127.0.0.1', port)
      try {
        // HELLO needs 6.0, which every profile has.
        conn.write(commandFrame('HELLO', String(protocol)))
        await conn.readRawFrame()

        const set = protocol === 3 ? '~' : '*'
        const flags =
          profile === 'valkey-8.0'
            ? `${set}1\r\n+noscript\r\n`
            : `${set}2\r\n+noscript\r\n+stale\r\n`
        const entry =
          `*10\r\n${bulk('script|show')}:3\r\n${flags}:0\r\n:0\r\n:0\r\n` +
          `${set}2\r\n+@slow\r\n+@scripting\r\n` +
          `${set}0\r\n${set}0\r\n${set}0\r\n`
        const missing = protocol === 3 ? '_\r\n' : '$-1\r\n'
        await expectReply(
          conn,
          ['COMMAND', 'INFO', 'script|show'],
          `*1\r\n${valkey ? entry : missing}`,
        )
      } finally {
        conn.close()
      }
    })
  }

  test(
    'COMMAND LIST names it on Valkey only',
    { skip: legacy && 'no COMMAND LIST before 7.0' },
    async () => {
      await expectReply(
        connection,
        ['COMMAND', 'LIST', 'FILTERBY', 'PATTERN', 'script|s*'],
        valkey ? `*1\r\n${bulk('script|show')}` : '*0\r\n',
      )
    },
  )
})

import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { expectReply } from '../raw-tcp/helpers'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'

/**
 * PFDEBUG and PFSELFTEST (#345), captured from redis-server 6.2.14, 7.0.15,
 * 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 8.1.0, 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'
const hasSimd = ['redis-8.0', 'valkey-8.1', 'valkey-9.0'].includes(profile)

const OK = '+OK\r\n'
const MISSING = '-ERR The specified key does not exist\r\n'
const WRONG_TYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const INVALID_HLL =
  '-WRONGTYPE Key is not a valid HyperLogLog string value.\r\n'
const CORRUPTED = '-INVALIDOBJ Corrupted HLL object detected\r\n'
const ARITY = "-ERR wrong number of arguments for 'pfdebug' command\r\n"
const NOT_SPARSE = '-ERR HLL encoding is not sparse\r\n'
const NO_SWITCH = '-ERR Argument must be ON or OFF\r\n'

/** A sparse value with these register opcodes. */
function hll(registers: string): Buffer {
  return Buffer.from(`HYLL\x01${'\0'.repeat(11)}${registers}`, 'latin1')
}

function bulk(text: string): string {
  return `$${text.length}\r\n${text}\r\n`
}

describe(`PFDEBUG and PFSELFTEST (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  let other: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    other = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    other?.close()
    await testRunner.cleanup()
  })

  async function reply(...args: string[]): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  const fresh = () => `pfdebug:${randomKey()}`

  async function added(...elements: string[]): Promise<string> {
    const key = fresh()
    await expectReply(conn, ['PFADD', key, ...elements], ':1\r\n')
    return key
  }

  async function stored(registers: string): Promise<string> {
    const key = fresh()
    await expectReply(conn, ['SET', key, hll(registers)], OK)
    return key
  }

  test('ENCODING, DECODE and TODENSE', async () => {
    const key = await added('a', 'b', 'c')
    await expectReply(conn, ['PFDEBUG', 'ENCODING', key], '+sparse\r\n')
    await expectReply(
      conn,
      ['PFDEBUG', 'decode', key],
      bulk('Z:8436 v:1,1 Z:4274 v:2,1 Z:3068 v:1,1 Z:603'),
    )
    await expectReply(conn, ['PFDEBUG', 'ToDense', key], ':1\r\n')
    await expectReply(conn, ['PFDEBUG', 'TODENSE', key], ':0\r\n')
    await expectReply(conn, ['PFDEBUG', 'ENCODING', key], '+dense\r\n')
    await expectReply(conn, ['PFDEBUG', 'DECODE', key], NOT_SPARSE)
    await expectReply(conn, ['STRLEN', key], ':12304\r\n')
    await expectReply(conn, ['PFCOUNT', key], ':3\r\n')
  })

  test('DECODE prints the opcodes as they are, valid or not', async () => {
    const rows = [
      ['\x7f\xff', 'Z:16384'],
      ['\x00\x3f\x40\x00\x80\xff', 'z:1 z:64 Z:1 v:1,1 v:32,4'],
      ['', ''],
      // An XZERO cut short: its second byte reads as 0.
      ['\x41', 'Z:257'],
    ] as const
    for (const [registers, decoded] of rows) {
      const key = await stored(registers)
      await expectReply(conn, ['PFDEBUG', 'DECODE', key], bulk(decoded))
    }
  })

  test('GETREG answers every register and leaves the value dense', async () => {
    const key = await added('a')
    const registers = new Array<number>(16384).fill(0)
    registers[12711] = 2
    await expectReply(
      conn,
      ['PFDEBUG', 'GETREG', key],
      `*16384\r\n${registers.map(value => `:${value}\r\n`).join('')}`,
    )
    await expectReply(conn, ['PFDEBUG', 'ENCODING', key], '+dense\r\n')
  })

  test('a corrupted value is not converted', async () => {
    const key = await stored('\x7f\xfe')
    await expectReply(conn, ['PFDEBUG', 'GETREG', key], CORRUPTED)
    await expectReply(conn, ['PFDEBUG', 'TODENSE', key], CORRUPTED)
    await expectReply(conn, ['PFDEBUG', 'ENCODING', key], '+sparse\r\n')
  })

  test('any subcommand makes the string raw', async () => {
    for (const subcommand of ['ENCODING', 'DECODE', 'NOPE']) {
      const key = await stored('\x7f\xff')
      await expectReply(conn, ['OBJECT', 'ENCODING', key], bulk('embstr'))
      await reply('PFDEBUG', subcommand, key)
      await expectReply(conn, ['OBJECT', 'ENCODING', key], bulk('raw'))
    }
  })

  test('a conversion keeps the TTL and a WATCH', async () => {
    const key = await added('a')
    await expectReply(conn, ['EXPIRE', key, '1000'], ':1\r\n')
    await expectReply(conn, ['WATCH', key], OK)
    await expectReply(other, ['PFDEBUG', 'TODENSE', key], ':1\r\n')
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['TTL', key], '+QUEUED\r\n')
    assert.match(await reply('EXEC'), /^\*1\r\n:\d+\r\n$/)
  })

  test('errors, in the order they are checked', async () => {
    const [list, text] = [fresh(), fresh()]
    const key = await added('a')
    await expectReply(conn, ['RPUSH', list, 'x'], ':1\r\n')
    await expectReply(conn, ['SET', text, 'foo'], OK)

    await expectReply(conn, ['PFDEBUG', 'NoPe', fresh()], MISSING)
    await expectReply(conn, ['PFDEBUG', 'NoPe', list], WRONG_TYPE)
    await expectReply(conn, ['PFDEBUG', 'NoPe', text], INVALID_HLL)
    await expectReply(
      conn,
      ['PFDEBUG', 'NoPe', key],
      "-ERR Unknown PFDEBUG subcommand 'NoPe'\r\n",
    )
  })

  test('the subcommand ends at its first NUL', async () => {
    const key = await added('a')
    await expectReply(conn, ['PFDEBUG', 'encoding\0z', key], '+sparse\r\n')
    for (const [subcommand, echoed] of [
      ['enc\0oding', 'enc'],
      ['\0encoding', ''],
    ]) {
      await expectReply(
        conn,
        ['PFDEBUG', subcommand, key],
        `-ERR Unknown PFDEBUG subcommand '${echoed}'\r\n`,
      )
    }
    await expectReply(
      conn,
      ['PFDEBUG', 'encoding\0z', key, 'x'],
      legacy
        ? "-ERR Wrong number of arguments for the 'encoding' subcommand\r\n"
        : ARITY,
    )
  })

  test('argument counts', async () => {
    const key = await added('a')
    for (const args of [[], ['ENCODING'], ['HELP'], ['SIMD']]) {
      await expectReply(conn, ['PFDEBUG', ...args], ARITY)
    }
    // Redis 6.2 leaves extra arguments to the subcommand.
    for (const subcommand of ['GETREG', 'decode', 'ENCODING', 'TODENSE']) {
      await expectReply(
        conn,
        ['PFDEBUG', subcommand, key, 'x'],
        legacy
          ? `-ERR Wrong number of arguments for the '${subcommand}' subcommand\r\n`
          : ARITY,
      )
    }
    await expectReply(
      conn,
      ['PFDEBUG', 'ENCODING', fresh(), 'x'],
      legacy ? MISSING : ARITY,
    )
    await expectReply(
      conn,
      ['PFDEBUG', 'NOPE', key, 'x'],
      legacy ? "-ERR Unknown PFDEBUG subcommand 'NOPE'\r\n" : ARITY,
    )
    await expectReply(
      conn,
      ['PFSELFTEST', 'x'],
      "-ERR wrong number of arguments for 'pfselftest' command\r\n",
    )
  })

  test('from EXEC and from a script', async () => {
    const key = await added('a')
    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['PFDEBUG', 'ENCODING', key], '+QUEUED\r\n')
    await expectReply(conn, ['PFDEBUG', 'NOPE', key], '+QUEUED\r\n')
    await expectReply(
      conn,
      ['EXEC'],
      "*2\r\n+sparse\r\n-ERR Unknown PFDEBUG subcommand 'NOPE'\r\n",
    )
    await expectReply(
      conn,
      ['EVAL', "return redis.call('PFDEBUG', 'TODENSE', KEYS[1])", '1', key],
      ':1\r\n',
    )
  })

  test('SIMD without the switch is an unknown subcommand', async t => {
    if (hasSimd) return t.skip('this release has PFDEBUG SIMD')
    await expectReply(conn, ['PFDEBUG', 'SIMD', fresh()], MISSING)
    await expectReply(
      conn,
      ['PFDEBUG', 'simd', await added('a')],
      "-ERR Unknown PFDEBUG subcommand 'simd'\r\n",
    )
  })

  test('SIMD ON and OFF', async t => {
    if (!hasSimd) return t.skip('added in Redis 8.0 and Valkey 8.1')
    // `disabled` on a real server whose CPU lacks the instructions.
    const enabled = await reply('PFDEBUG', 'SIMD', 'ON')
    assert.match(enabled, /^\+(en|dis)abled\r\n$/)

    // Anything else gets the error and the state: two replies to one command.
    async function neither(state: string): Promise<void> {
      await expectReply(conn, ['PFDEBUG', 'SIMD', fresh()], NO_SWITCH)
      assert.strictEqual((await conn.readRawFrame()).toString(), state)
    }
    await neither(enabled)
    await expectReply(conn, ['PFDEBUG', 'simd', 'off'], '+disabled\r\n')
    await neither('+disabled\r\n')

    // Both words end at their first NUL.
    await expectReply(conn, ['PFDEBUG', 'SIMD', 'on\0x'], enabled)
    await expectReply(conn, ['PFDEBUG', 'simd\0z', 'off\0x'], '+disabled\r\n')

    await expectReply(conn, ['MULTI'], OK)
    await expectReply(conn, ['PFDEBUG', 'SIMD', 'x'], '+QUEUED\r\n')
    await expectReply(conn, ['ECHO', 'tail'], '+QUEUED\r\n')
    // The second reply takes the place of ECHO's, which follows the array.
    await expectReply(conn, ['EXEC'], `*2\r\n${NO_SWITCH}+disabled\r\n`)
    assert.strictEqual((await conn.readRawFrame()).toString(), bulk('tail'))

    // A script reads the first reply only.
    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('PFDEBUG', 'SIMD', 'x')", '0'],
      NO_SWITCH,
    )
    await expectReply(conn, ['PFDEBUG', 'SIMD', 'ON'], enabled)
  })

  test('PFSELFTEST', async () => {
    await expectReply(conn, ['PFSELFTEST'], OK)
  })

  test('COMMAND GETKEYS and INFO', async () => {
    await expectReply(
      conn,
      ['COMMAND', 'GETKEYS', 'PFDEBUG', 'ENCODING', 'k'],
      `*1\r\n${bulk('k')}`,
    )
    if (!legacy) {
      await expectReply(
        conn,
        ['COMMAND', 'GETKEYSANDFLAGS', 'PFDEBUG', 'ENCODING', 'k'],
        `*1\r\n*2\r\n${bulk('k')}*2\r\n+RW\r\n+access\r\n`,
      )
    }
    const infos = [
      [
        'pfdebug',
        `:${legacy ? -3 : 3}\r\n*3\r\n+write\r\n+denyoom\r\n+admin\r\n:2\r\n:2\r\n:1\r\n` +
          '*5\r\n+@write\r\n+@hyperloglog\r\n+@admin\r\n+@slow\r\n+@dangerous\r\n',
      ],
      [
        'pfselftest',
        ':1\r\n*1\r\n+admin\r\n:0\r\n:0\r\n:0\r\n' +
          '*4\r\n+@hyperloglog\r\n+@admin\r\n+@slow\r\n+@dangerous\r\n',
      ],
    ]
    for (const [name, fields] of infos) {
      const info = await reply('COMMAND', 'INFO', name)
      const expected = `*1\r\n*${legacy ? 7 : 10}\r\n${bulk(name)}${fields}`
      assert.strictEqual(info.slice(0, expected.length), expected)
    }
  })
})

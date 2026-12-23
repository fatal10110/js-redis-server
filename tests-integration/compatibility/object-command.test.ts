import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { setTimeout as sleep } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import {
  activeProfile,
  commandFrame,
  randomKey,
  scriptPcallRejection,
} from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * OBJECT as a container command (#117, #595): its errors, HELP, null replies
 * and access data (IDLETIME, FREQ). The encodings are in
 * object-encoding.test.ts.
 *
 * Every expectation follows `REDIS_COMPAT` and was probed on redis-server
 * 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0, so the
 * file runs unchanged against a real server of every profile.
 */
const testRunner = new TestRunner()
const profile = activeProfile
/** 7.0+: subcommands are looked up in the command table. */
const inTable = profile !== 'redis-6.2'

const EXECABORT =
  '-EXECABORT Transaction discarded because of previous errors.\r\n'
const WRONG_CONTAINER_ARITY =
  "-ERR wrong number of arguments for 'object' command\r\n"
const SWITCHING =
  'Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.'

function unknownSubcommand(typed: string): string {
  return inTable
    ? `-ERR unknown subcommand '${typed}'. Try OBJECT HELP.\r\n`
    : `-ERR Unknown subcommand or wrong number of arguments for '${typed}'. Try OBJECT HELP.\r\n`
}

function wrongArity(typed: string): string {
  return inTable
    ? `-ERR wrong number of arguments for 'object|${typed.toLowerCase()}' command\r\n`
    : unknownSubcommand(typed)
}

const HELP = [
  'OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:',
  'ENCODING <key>',
  '    Return the kind of internal representation used in order to store the value',
  '    associated with a <key>.',
  'FREQ <key>',
  '    Return the access frequency index of the <key>. The returned integer is',
  '    proportional to the logarithm of the recent access frequency of the key.',
  'IDLETIME <key>',
  '    Return the idle time of the <key>, that is the approximated number of',
  '    seconds elapsed since the last access to the key.',
  'REFCOUNT <key>',
  '    Return the number of references of the value associated with the specified',
  '    <key>.',
  'HELP',
  profile === 'redis-6.2' || profile === 'redis-7.0'
    ? '    Prints this help.'
    : '    Print this help.',
]

describe(`OBJECT (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  let port: number

  before(async () => {
    port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function send(...args: (string | Buffer)[]): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  async function sendInteger(...args: (string | Buffer)[]): Promise<number> {
    const reply = await send(...args)
    assert.match(reply, /^:\d+\r\n$/)
    return Number(reply.slice(1, -2))
  }

  test('an unknown subcommand', async () => {
    assert.strictEqual(await send('OBJECT'), WRONG_CONTAINER_ARITY)
    assert.strictEqual(await send('OBJECT', 'FOO'), unknownSubcommand('FOO'))
    assert.strictEqual(
      await send('OBJECT', 'foo', randomKey()),
      unknownSubcommand('foo'),
    )
    // U+212A KELVIN SIGN folds to `k` in Unicode, never on the server.
    assert.strictEqual(
      await send('OBJECT', 'FREQ\u212a', randomKey()),
      unknownSubcommand('FREQ\u212a'),
    )
    assert.strictEqual(
      await send('OBJECT', '\u212aEY', randomKey()),
      unknownSubcommand('\u212aEY'),
    )
    // The bytes come back as sent, valid UTF-8 or not.
    conn.write(commandFrame('OBJECT', Buffer.from([0xff, 0xfe]), 'k'))
    assert.deepStrictEqual(
      await conn.readRawFrame(),
      Buffer.from(unknownSubcommand('\xff\xfe'), 'latin1'),
    )
  })

  test('a wrong number of arguments', async () => {
    for (const [subcommand, ...args] of [
      ['ENCODING'],
      ['ENCODING', 'a', 'b'],
      ['freq'],
      ['IdleTime', 'a', 'b'],
      ['REFCOUNT'],
      ['HELP', 'x'],
    ]) {
      assert.strictEqual(
        await send('OBJECT', subcommand, ...args),
        wrongArity(subcommand),
        subcommand,
      )
    }
  })

  test('MULTI refuses an unknown subcommand from 7.0; 6.2 queues it', async () => {
    const key = randomKey()
    assert.strictEqual(await send('MULTI'), '+OK\r\n')
    assert.strictEqual(await send('OBJECT', 'ENCODING', key), '+QUEUED\r\n')
    assert.strictEqual(
      await send('OBJECT', 'FOO'),
      inTable ? unknownSubcommand('FOO') : '+QUEUED\r\n',
    )
    assert.strictEqual(
      await send('EXEC'),
      inTable ? EXECABORT : `*2\r\n$-1\r\n${unknownSubcommand('FOO')}`,
    )
  })

  test('a script', async () => {
    const key = randomKey()
    const pcall = (...args: string[]) =>
      send(
        'EVAL',
        `return redis.pcall('OBJECT', ${args.map(arg => `'${arg}'`).join(', ')})`,
        '0',
      )
    await send('SET', key, '5')
    assert.strictEqual(await pcall('ENCODING', key), '$3\r\nint\r\n')
    assert.strictEqual(await pcall('ENCODING', randomKey()), '$-1\r\n')

    const refused = await pcall('FOO')
    if (!inTable) {
      assert.strictEqual(refused, unknownSubcommand('FOO'))
      return
    }
    const server = profile.startsWith('valkey') ? '' : 'Redis '
    assert.ok(
      scriptPcallRejection(`ERR Unknown ${server}command called from script`)(
        new Error(refused.slice(1, -2)),
      ),
      refused,
    )
  })

  test('HELP is an array of status lines', async () => {
    const expected = `*${HELP.length}\r\n${HELP.map(line => `+${line}\r\n`).join('')}`
    assert.strictEqual(await send('OBJECT', 'HELP'), expected)
    assert.strictEqual(await send('object', 'help'), expected)
  })

  test('a missing key is null, on RESP3 too', async () => {
    // FREQ as well: the key is looked up before the eviction policy.
    const subcommands = ['ENCODING', 'REFCOUNT', 'IDLETIME', 'FREQ']
    for (const subcommand of subcommands) {
      assert.strictEqual(
        await send('OBJECT', subcommand, randomKey()),
        '$-1\r\n',
      )
    }
    const resp3 = await RawRedisConnection.connect('127.0.0.1', port)
    try {
      resp3.write(commandFrame('HELLO', '3'))
      await resp3.readRawFrame()
      for (const subcommand of subcommands) {
        resp3.write(commandFrame('OBJECT', subcommand, randomKey()))
        assert.strictEqual((await resp3.readRawFrame()).toString(), '_\r\n')
      }
    } finally {
      resp3.close()
    }
  })

  test('COMMAND GETKEYS and INFO', async () => {
    assert.strictEqual(
      await send('COMMAND', 'GETKEYS', 'OBJECT', 'ENCODING', 'k'),
      '*1\r\n$1\r\nk\r\n',
    )
    const info = await send('COMMAND', 'INFO', 'object')
    assert.match(
      info,
      inTable
        ? /^\*1\r\n\*10\r\n\$6\r\nobject\r\n:-2\r\n\*0\r\n:0\r\n:0\r\n:0\r\n/
        : /^\*1\r\n\*7\r\n\$6\r\nobject\r\n:-2\r\n\*2\r\n\+readonly\r\n\+random\r\n:2\r\n:2\r\n:1\r\n/,
    )
    const encoding = await send('COMMAND', 'INFO', 'object|encoding')
    assert.match(
      encoding,
      inTable
        ? /^\*1\r\n\*10\r\n\$15\r\nobject\|encoding\r\n:3\r\n\*1\r\n\+readonly\r\n:2\r\n:2\r\n:1\r\n/
        : /^\*1\r\n(\$-1|\*-1)\r\n$/,
    )
  })

  test('IDLETIME counts the seconds since the last access', async () => {
    const key = randomKey()
    const untouched = randomKey()
    await send('SET', key, 'v')
    await send('SET', untouched, 'v')
    await sleep(2500)
    // None of these is an access.
    for (const command of ['TTL', 'PTTL', 'TYPE', 'EXISTS']) {
      await send(command, key)
    }
    await send('OBJECT', 'ENCODING', key)
    assert.ok((await sendInteger('OBJECT', 'IDLETIME', key)) >= 2)
    await send('GET', key)
    assert.ok((await sendInteger('OBJECT', 'IDLETIME', key)) <= 1)

    if (profile === 'redis-6.2' || profile === 'redis-7.0') return
    // CLIENT NO-TOUCH (7.2) leaves only TOUCH an access.
    const quiet = await RawRedisConnection.connect('127.0.0.1', port)
    try {
      for (const command of [
        ['CLIENT', 'NO-TOUCH', 'ON'],
        ['GET', untouched],
      ]) {
        quiet.write(commandFrame(...command))
        await quiet.readRawFrame()
      }
      assert.ok((await sendInteger('OBJECT', 'IDLETIME', untouched)) >= 2)
      quiet.write(commandFrame('TOUCH', untouched))
      await quiet.readRawFrame()
      assert.ok((await sendInteger('OBJECT', 'IDLETIME', untouched)) <= 1)
    } finally {
      quiet.close()
    }
  })

  async function dump(key: string): Promise<Buffer> {
    conn.write(commandFrame('DUMP', key))
    const reply = await conn.readRawFrame()
    return reply.subarray(reply.indexOf('\n') + 1, -2)
  }

  test('RESTORE sets the idle time', async () => {
    const key = randomKey()
    await send('SET', key, 'v')
    const payload = await dump(key)
    const restored = randomKey()
    await send('RESTORE', restored, '0', payload, 'IDLETIME', '1000')
    const idle = await sendInteger('OBJECT', 'IDLETIME', restored)
    assert.ok(idle >= 1000 && idle <= 1002, String(idle))
  })

  test('FREQ needs an LFU policy, and IDLETIME any other', async () => {
    const key = randomKey()
    await send('SET', key, 'v')
    assert.strictEqual(
      await send('OBJECT', 'FREQ', key),
      `-ERR An LFU maxmemory policy is not selected, access frequency not tracked. ${SWITCHING}\r\n`,
    )

    await send('CONFIG', 'SET', 'maxmemory-policy', 'allkeys-lfu')
    try {
      assert.strictEqual(
        await send('OBJECT', 'IDLETIME', key),
        `-ERR An LFU maxmemory policy is selected, idle time not tracked. ${SWITCHING}\r\n`,
      )
      assert.strictEqual(
        await send('OBJECT', 'IDLETIME', randomKey()),
        '$-1\r\n',
      )
      // 5 at first, and the next access always counts; later ones may.
      const counted = randomKey()
      await send('SET', counted, 'v')
      assert.strictEqual(await send('OBJECT', 'FREQ', counted), ':5\r\n')
      await send('TYPE', counted)
      assert.strictEqual(await send('OBJECT', 'FREQ', counted), ':5\r\n')
      const payload = await dump(counted)
      assert.strictEqual(await send('OBJECT', 'FREQ', counted), ':6\r\n')

      const restored = randomKey()
      await send('RESTORE', restored, '0', payload, 'FREQ', '50')
      assert.strictEqual(await send('OBJECT', 'FREQ', restored), ':50\r\n')
    } finally {
      await send('CONFIG', 'SET', 'maxmemory-policy', 'noeviction')
    }
  })
})

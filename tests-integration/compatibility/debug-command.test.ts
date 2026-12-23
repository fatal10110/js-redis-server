import { after, before, describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'

import {
  createRedisServer,
  type CompatibilitySpec,
  type RedisServerHandle,
} from '../../src'
import { legacy, SCRIPT_LIB } from '../profile-wording'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { expectReply, send } from '../raw-tcp/helpers'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * DEBUG (#119): refused from Redis 7.0 on unless the server was started with
 * `enable-debug-command`, and what SLEEP, RELOAD, OBJECT and JMAP answer where
 * it runs.
 *
 * Every expectation follows `REDIS_COMPAT` and was probed on redis-server
 * 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 *
 * A real server allows DEBUG only if it was started that way, so each half of
 * the file skips on a real server of the other kind. To run the second one:
 * `probe.py up -p <profile> --args '--enable-debug-command yes'`.
 */
const testRunner = new TestRunner()
const isMock = (process.env.TEST_BACKEND ?? 'mock') === 'mock'
const profile = activeProfile
const valkey = profile.startsWith('valkey-')

const NOT_ALLOWED =
  '-ERR DEBUG command not allowed. If the enable-debug-command option is set to "local", you can run it from a local connection, otherwise you need to set this option in the configuration file, and then restart the server.\r\n'
const EXECABORT =
  '-EXECABORT Transaction discarded because of previous errors.\r\n'

function unknown(typed: string): string {
  return `-ERR ${legacy ? 'Unknown' : 'unknown'} subcommand or wrong number of arguments for '${typed}'. Try DEBUG HELP.\r\n`
}

async function ask(
  conn: RawRedisConnection,
  ...args: string[]
): Promise<string> {
  conn.write(commandFrame(...args))
  return (await conn.readRawFrame()).toString()
}

/** `yes`, `no` or `local`; 6.2 has no such option and always allows DEBUG. */
async function debugAllowed(conn: RawRedisConnection): Promise<boolean> {
  const reply = await ask(conn, 'CONFIG', 'GET', 'enable-debug-command')
  return legacy || reply.includes('\r\nyes\r\n')
}

describe(`DEBUG by default (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  let allowed: boolean

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    allowed = await debugAllowed(conn)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  function skips(t: TestContext): boolean {
    if (allowed) t.skip('this server allows DEBUG')
    return allowed
  }

  test('every form is refused', async t => {
    if (skips(t)) return
    for (const args of [
      ['SLEEP', '0'],
      ['RELOAD'],
      ['OBJECT', randomKey()],
      ['JMAP'],
      ['nope', 'x'],
    ]) {
      await expectReply(conn, ['DEBUG', ...args], NOT_ALLOWED)
    }
  })

  test('the refusal discards the transaction', async t => {
    if (skips(t)) return
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, ['DEBUG', 'SLEEP', '0'], NOT_ALLOWED)
    await expectReply(conn, ['EXEC'], EXECABORT)
  })

  test('the arity is checked first', async () => {
    await expectReply(
      conn,
      ['DEBUG'],
      "-ERR wrong number of arguments for 'debug' command\r\n",
    )
  })

  test('scripts cannot call it', async () => {
    const message = legacy
      ? `-@user_script: 1: ${SCRIPT_LIB.notAllowed}\r\n`
      : `-ERR ${SCRIPT_LIB.notAllowed}\r\n`
    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('DEBUG','SLEEP','0')", '0'],
      message,
    )
  })

  test('enable-debug-command is set at startup only', async t => {
    if (!legacy && !skips(t)) {
      await expectReply(
        conn,
        ['CONFIG', 'GET', 'enable-debug-command'],
        '*2\r\n$20\r\nenable-debug-command\r\n$2\r\nno\r\n',
      )
    }
    await expectReply(
      conn,
      ['CONFIG', 'SET', 'enable-debug-command', 'yes'],
      legacy
        ? '-ERR Unsupported CONFIG parameter: enable-debug-command\r\n'
        : "-ERR CONFIG SET failed (possibly related to argument 'enable-debug-command') - can't set immutable config\r\n",
    )
  })

  test('COMMAND INFO', async () => {
    await expectReply(
      conn,
      ['COMMAND', 'INFO', 'debug'],
      `*1\r\n*${legacy ? 7 : 10}\r\n$5\r\ndebug\r\n:-2\r\n` +
        '*4\r\n+admin\r\n+noscript\r\n+loading\r\n+stale\r\n:0\r\n:0\r\n:0\r\n' +
        '*3\r\n+@admin\r\n+@slow\r\n+@dangerous\r\n' +
        (legacy ? '' : '*0\r\n*0\r\n*0\r\n'),
    )
  })
})

describe(`DEBUG where it is allowed (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  let port: number
  let mock: RedisServerHandle | undefined
  let allowed: boolean

  before(async () => {
    if (isMock) {
      mock = await createRedisServer({
        enableDebugCommand: 'yes',
        compatibility: profile as CompatibilitySpec,
      })
      port = mock.port
    } else {
      port = await testRunner.setupRawStandalone()
    }
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    allowed = await debugAllowed(conn)
  })

  after(async () => {
    conn?.close()
    await mock?.close()
    await testRunner.cleanup()
  })

  function skips(t: TestContext): boolean {
    if (!allowed) t.skip('needs a server with enable-debug-command yes')
    return !allowed
  }

  /** DEBUG OBJECT's reply without what differs from run to run. */
  async function debugObject(...args: string[]): Promise<string> {
    return (await ask(conn, 'DEBUG', 'OBJECT', ...args))
      .replace(/^\+Value at:0x[0-9a-f]+ /, '')
      .replace(/ lru:\d+ lru_seconds_idle:\d+/, ' <lru>')
      .replace(/ lfu_freq:\d+ lfu_access_time_minutes:\d+/, ' <lfu>')
      .replace('\r\n', '')
  }
  const access = valkey ? '<lru> <lfu>' : '<lru>'

  test('an unknown subcommand, JMAP included, or a wrong count', async t => {
    if (skips(t)) return
    for (const [typed, ...rest] of [
      ['JMAP'],
      ['jmap', 'x'],
      ['nope'],
      ['OBJECT'],
      ['Sleep'],
      ['SLEEP', '0', '0'],
      ['OBJECT', 'a', 'b', 'c'],
    ]) {
      await expectReply(conn, ['DEBUG', typed, ...rest], unknown(typed))
    }
  })

  test('SLEEP stalls every client', async t => {
    if (skips(t)) return
    const other = await RawRedisConnection.connect('127.0.0.1', port)
    try {
      await send(other, ['PING'])
      const started = performance.now()
      conn.write(commandFrame('DEBUG', 'SLEEP', '0.3'))
      // Sent once the server sleeps: the two connections are not ordered.
      await new Promise(resolve => setTimeout(resolve, 50))
      await expectReply(other, ['PING'], '+PONG\r\n')
      assert.ok(performance.now() - started >= 280)
      assert.strictEqual((await conn.readRawFrame()).toString(), '+OK\r\n')
    } finally {
      other.close()
    }
  })

  test('SLEEP reads its time as strtod() does', async t => {
    if (skips(t)) return
    const fastFloat = profile === 'redis-8.0' || profile === 'valkey-9.0'
    for (const [time, sleeps] of [
      ['0.1', true],
      ['+1e-1x', true],
      [' 0.1', !fastFloat],
      ['0x1p-3', !fastFloat],
      ['abc', false],
      ['', false],
      ['-1', false],
      ['inf', false],
      ['nan', false],
      ['1e300', false],
    ] as const) {
      const started = performance.now()
      await expectReply(conn, ['DEBUG', 'SLEEP', time], '+OK\r\n')
      assert.strictEqual(performance.now() - started >= 90, sleeps, time)
    }
  })

  test('is queued in MULTI', async t => {
    if (skips(t)) return
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, ['DEBUG', 'SLEEP', '0'], '+QUEUED\r\n')
    await expectReply(conn, ['DEBUG', 'RELOAD'], '+QUEUED\r\n')
    await expectReply(conn, ['DEBUG', 'nope'], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*3\r\n+OK\r\n+OK\r\n${unknown('nope')}`)
  })

  test('OBJECT describes a value', async t => {
    if (skips(t)) return
    const key = randomKey()
    const listpacks = !legacy
    const smallLists = !legacy && profile !== 'redis-7.0'
    const packed = legacy ? 'ziplist' : 'listpack'
    // Valkey 8.1+ shares no integers.
    const shared = profile === 'valkey-9.0' ? 1 : 2147483647
    const cases: [string[], string][] = [
      [
        ['SET', '12'],
        `refcount:${shared} encoding:int serializedlength:2 ${access}`,
      ],
      [
        ['SET', '123456'],
        `refcount:1 encoding:int serializedlength:5 ${access}`,
      ],
      [
        ['SET', 'hello'],
        `refcount:1 encoding:embstr serializedlength:6 ${access}`,
      ],
      [
        ['SET', 'x'.repeat(60)],
        `refcount:1 encoding:raw serializedlength:12 ${access}`,
      ],
      [
        ['RPUSH', 'a', 'b', 'c'],
        smallLists
          ? `refcount:1 encoding:listpack serializedlength:19 ${access}`
          : `refcount:1 encoding:quicklist serializedlength:${legacy ? 22 : 19} ${access}` +
            ` ql_nodes:1 ql_avg_node:3.00 ql_${packed}_max:-2 ql_compressed:0 ql_uncompressed_size:${legacy ? 20 : 16}`,
      ],
      [
        ['RPUSH', ...Array<string>(25).fill('v'.repeat(4000))],
        `refcount:1 encoding:quicklist serializedlength:${legacy ? 1560 : 1496} ${access}` +
          ` ql_nodes:13 ql_avg_node:1.92 ql_${packed}_max:-2 ql_compressed:0 ql_uncompressed_size:${legacy ? 100266 : 100191}`,
      ],
      [
        ['HSET', 'f', 'v'],
        `refcount:1 encoding:${packed} serializedlength:${listpacks ? 14 : 18} ${access}`,
      ],
      [
        ['SADD', '1', '2'],
        `refcount:1 encoding:intset serializedlength:13 ${access}`,
      ],
      [
        ['ZADD', '1', 'a'],
        `refcount:1 encoding:${packed} serializedlength:${listpacks ? 13 : 17} ${access}`,
      ],
      [
        ['XADD', '1-1', 'f', 'v'],
        `refcount:1 encoding:stream serializedlength:${listpacks ? 57 : 52} ${access}`,
      ],
    ]
    for (const [[command, ...args], expected] of cases) {
      await send(conn, ['DEL', key])
      await send(conn, [command, key, ...args])
      assert.strictEqual(await debugObject(key), expected)
    }
  })

  test('OBJECT leaves field deadlines out of the length', async t => {
    if (skips(t)) return
    if (!['redis-7.4', 'redis-8.0', 'valkey-9.0'].includes(profile)) {
      t.skip('no hash field TTLs')
      return
    }
    const key = randomKey()
    const describes = async (encoding: string, length: number) =>
      assert.strictEqual(
        await debugObject(key),
        `refcount:1 encoding:${encoding} serializedlength:${length} ${access}`,
      )
    const expire = (seconds: string, field: string) =>
      expectReply(
        conn,
        ['HEXPIRE', key, seconds, 'FIELDS', '1', field],
        '*1\r\n:1\r\n',
      )
    const persist = (field: string) =>
      expectReply(conn, ['HPERSIST', key, 'FIELDS', '1', field], '*1\r\n:1\r\n')

    await send(conn, ['HSET', key, 'a', '1', 'b', '2'])
    await expire('100', 'a')
    await describes(valkey ? 'hashtable' : 'listpackex', valkey ? 9 : 30)
    await persist('a')
    await describes(valkey ? 'hashtable' : 'listpackex', valkey ? 9 : 22)

    const limit = 'hash-max-listpack-entries'
    const configured = (await ask(conn, 'CONFIG', 'GET', limit)).split(
      '\r\n',
    )[4]
    await expectReply(conn, ['CONFIG', 'SET', limit, '0'], '+OK\r\n')
    try {
      await send(conn, ['DEL', key])
      await send(conn, ['HSET', key, 'a', '1', 'b', '2'])
      await expire('100', 'a')
      await describes('hashtable', valkey ? 9 : 11)
      await persist('a')
      await describes('hashtable', 9)
    } finally {
      await expectReply(conn, ['CONFIG', 'SET', limit, configured], '+OK\r\n')
    }
  })

  test('OBJECT: a missing key and a second argument', async t => {
    if (skips(t)) return
    const list = randomKey()
    await expectReply(conn, ['DEBUG', 'OBJECT', list], '-ERR no such key\r\n')
    await send(conn, [
      'RPUSH',
      list,
      ...Array<string>(25).fill('v'.repeat(4000)),
    ])
    if (!valkey) {
      await expectReply(
        conn,
        ['DEBUG', 'OBJECT', list, 'fast'],
        unknown('OBJECT'),
      )
      return
    }
    assert.strictEqual(
      await debugObject(list, 'FAST'),
      `refcount:1 encoding:quicklist ${access} ql_nodes:13 ql_avg_node:1.92 ql_listpack_max:-2 ql_compressed:0`,
    )
    assert.strictEqual(await debugObject(list, 'x'), await debugObject(list))
  })

  test('RELOAD keeps the data and rebuilds the encodings', async t => {
    if (skips(t)) return
    const run = randomKey()
    const [string, hash] = [`${run}:s`, `${run}:h`]
    await send(conn, ['SET', string, 'v', 'PX', '100000'])
    await send(conn, ['HSET', hash, 'f', 'x'.repeat(100)])
    await send(conn, ['HSET', hash, 'f', 'v'])
    await expectReply(conn, ['OBJECT', 'ENCODING', hash], '$9\r\nhashtable\r\n')

    await expectReply(conn, ['debug', 'reload'], '+OK\r\n')

    await expectReply(conn, ['GET', string], '$1\r\nv\r\n')
    assert.match(await ask(conn, 'PTTL', string), /^:9\d{4}\r\n$/)
    await expectReply(conn, ['HGET', hash, 'f'], '$1\r\nv\r\n')
    await expectReply(
      conn,
      ['OBJECT', 'ENCODING', hash],
      legacy ? '$7\r\nziplist\r\n' : '$8\r\nlistpack\r\n',
    )
  })

  test('RELOAD touches the watched keys that exist', async t => {
    if (skips(t)) return
    const [present, missing] = [randomKey(), randomKey()]
    await send(conn, ['SET', present, 'v'])
    for (const [key, reply] of [
      [present, '*-1\r\n'],
      [missing, '*1\r\n+PONG\r\n'],
    ]) {
      await send(conn, ['WATCH', key])
      await expectReply(conn, ['DEBUG', 'RELOAD'], '+OK\r\n')
      await send(conn, ['MULTI'])
      await send(conn, ['PING'])
      await expectReply(conn, ['EXEC'], reply)
    }
  })

  test('RELOAD NOSAVE goes back to the last save, MERGE adds it', async t => {
    if (skips(t)) return
    const run = randomKey()
    const [old, added] = [`${run}:old`, `${run}:added`]
    await send(conn, ['SET', old, 'saved'])
    await expectReply(conn, ['DEBUG', 'RELOAD'], '+OK\r\n')
    await send(conn, ['SET', old, 'changed'])
    await send(conn, ['SET', added, 'v'])

    await expectReply(
      conn,
      ['DEBUG', 'RELOAD', 'nosave', 'NOFLUSH', 'MERGE'],
      '+OK\r\n',
    )
    await expectReply(conn, ['GET', old], '$5\r\nsaved\r\n')
    await expectReply(conn, ['GET', added], '$1\r\nv\r\n')

    await expectReply(conn, ['DEBUG', 'RELOAD', 'NOSAVE'], '+OK\r\n')
    await expectReply(conn, ['GET', added], '$-1\r\n')
  })

  test('SAVE and BGSAVE write the file RELOAD NOSAVE loads', async t => {
    if (skips(t)) return
    const key = randomKey()
    const set = (value: string) =>
      expectReply(conn, ['SET', key, value], '+OK\r\n')
    const reloads = async (value: string) => {
      await expectReply(conn, ['DEBUG', 'RELOAD', 'NOSAVE'], '+OK\r\n')
      await expectReply(conn, ['GET', key], `$1\r\n${value}\r\n`)
    }
    const pause = (ms: number) =>
      new Promise(resolve => setTimeout(resolve, ms))
    const lastSave = async () => Number((await ask(conn, 'LASTSAVE')).slice(1))
    /** Runs `save` and waits until LASTSAVE, in whole seconds, shows it. */
    const saves = async (save: () => Promise<void>) => {
      const before = await lastSave()
      await pause(1100)
      await save()
      const deadline = Date.now() + 15_000
      while ((await lastSave()) <= before) {
        assert.ok(Date.now() < deadline, 'nothing was saved')
        await pause(50)
      }
    }

    await set('1')
    await expectReply(conn, ['SAVE'], '+OK\r\n')
    await set('2')
    await reloads('1')

    await set('2')
    await saves(() =>
      expectReply(conn, ['BGSAVE'], '+Background saving started\r\n'),
    )
    await set('3')
    await reloads('2')

    // 6.2 forks inside the EXEC, later versions save once it is over.
    await saves(async () => {
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await expectReply(conn, ['SET', key, '4'], '+QUEUED\r\n')
      await expectReply(conn, ['BGSAVE'], '+QUEUED\r\n')
      await expectReply(conn, ['SET', key, '5'], '+QUEUED\r\n')
      await expectReply(
        conn,
        ['EXEC'],
        `*3\r\n+OK\r\n+Background saving ${legacy ? 'started' : 'scheduled'}\r\n+OK\r\n`,
      )
    })
    await set('6')
    await reloads(legacy ? '4' : '5')

    await saves(() => expectReply(conn, ['DEBUG', 'RELOAD'], '+OK\r\n'))
  })

  test('RELOAD refuses another option before it saves or flushes', async t => {
    if (skips(t)) return
    await expectReply(
      conn,
      ['DEBUG', 'RELOAD', 'NOSAVE', 'x'],
      '-ERR DEBUG RELOAD only supports the MERGE, NOFLUSH and NOSAVE options.\r\n',
    )
  })
})

import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * MEMORY (#336). Its numbers depend on the allocator, so the byte counts are
 * checked for type and order only; everything else is exact.
 *
 * Every expectation follows `REDIS_COMPAT` and was probed on redis-server
 * 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0, so the
 * file runs unchanged against a real server of every profile.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const redis62 = profile === 'redis-6.2'
/** 7.4 and Valkey 8.0 replaced the per-database slot-to-keys count. */
const before74 = redis62 || profile === 'redis-7.0' || profile === 'redis-7.2'
const redis80 = profile === 'redis-8.0'

const SYNTAX_ERROR = '-ERR syntax error\r\n'
const NOT_AN_INTEGER = '-ERR value is not an integer or out of range\r\n'

const GETKEYS_WITHOUT_SUBCOMMAND = redis62
  ? '-ERR Invalid number of arguments specified for command\r\n'
  : profile === 'redis-7.0'
    ? "-ERR wrong number of arguments for 'command|getkeys' command\r\n"
    : '-ERR The command has no key arguments\r\n'

function unknownSubcommand(typed: string): string {
  return redis62
    ? `-ERR Unknown subcommand or wrong number of arguments for '${typed}'. Try MEMORY HELP.\r\n`
    : `-ERR unknown subcommand '${typed}'. Try MEMORY HELP.\r\n`
}

function wrongArity(typed: string): string {
  return redis62
    ? unknownSubcommand(typed)
    : `-ERR wrong number of arguments for 'memory|${typed.toLowerCase()}' command\r\n`
}

const HELP = [
  'MEMORY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:',
  'DOCTOR',
  '    Return memory problems reports.',
  ...(redis62
    ? [
        'MALLOC-STATS    Return internal statistics report from the memory allocator.',
      ]
    : [
        'MALLOC-STATS',
        '    Return internal statistics report from the memory allocator.',
      ]),
  'PURGE',
  '    Attempt to purge dirty pages for reclamation by the allocator.',
  'STATS',
  '    Return information about the memory usage of the server.',
  'USAGE <key> [SAMPLES <count>]',
  '    Return memory in bytes used by <key> and its value. Nested values are',
  redis62
    ? '    sampled up to <count> times (default: 5).'
    : '    sampled up to <count> times (default: 5, 0 means sample all).',
  'HELP',
  redis62 || profile === 'redis-7.0'
    ? '    Prints this help.'
    : '    Print this help.',
]

/** The MEMORY STATS fields around the `db.N` entries, in order. */
const STATS_BEFORE_DBS = [
  'peak.allocated',
  'total.allocated',
  'startup.allocated',
  'replication.backlog',
  ...(redis80 ? ['replica.fullsync.buffer'] : []),
  'clients.slaves',
  'clients.normal',
  ...(redis62 ? [] : ['cluster.links']),
  ...(profile === 'valkey-9.0'
    ? ['cluster.slot_import', 'cluster.slot_export']
    : []),
  'aof.buffer',
  'lua.caches',
  ...(redis62 ? [] : ['functions.caches']),
  ...(redis80 ? ['script.VMs'] : []),
]
const STATS_AFTER_DBS = [
  ...(before74
    ? []
    : ['overhead.db.hashtable.lut', 'overhead.db.hashtable.rehashing']),
  'overhead.total',
  ...(before74 ? [] : ['db.dict.rehashing.count']),
  'keys.count',
  'keys.bytes-per-key',
  'dataset.bytes',
  'dataset.percentage',
  'peak.percentage',
  'allocator.allocated',
  'allocator.active',
  'allocator.resident',
  ...(before74 ? [] : ['allocator.muzzy']),
  'allocator-fragmentation.ratio',
  'allocator-fragmentation.bytes',
  'allocator-rss.ratio',
  'allocator-rss.bytes',
  'rss-overhead.ratio',
  'rss-overhead.bytes',
  'fragmentation',
  'fragmentation.bytes',
]
const DB_FIELDS = [
  'overhead.hashtable.main',
  'overhead.hashtable.expires',
  ...(redis62 || !before74 ? [] : ['overhead.hashtable.slot-to-keys']),
]
const DOUBLES = /(\.percentage|\.ratio|^fragmentation)$/

function bulk(text: string): string {
  return `$${text.length}\r\n${text}\r\n`
}

/** Matches `names` in order, each with a value of its type. */
function fieldsPattern(names: readonly string[], resp3: boolean): string {
  const double = resp3 ? ',[^\\r]+\\r\\n' : '\\$\\d+\\r\\n[^\\r]+\\r\\n'
  return names
    .map(
      name =>
        bulk(name).replace(/[$.]/g, '\\$&') +
        (DOUBLES.test(name) ? double : ':-?\\d+\\r\\n'),
    )
    .join('')
}

function mapHeader(entries: number, resp3: boolean): string {
  return resp3 ? `%${entries}\r\n` : `*${entries * 2}\r\n`
}

/** Checks a whole MEMORY STATS reply; returns the databases it lists. */
function databasesInStats(reply: string, resp3: boolean): number[] {
  const database =
    '\\$\\d\\r\\ndb\\.\\d+\\r\\n' +
    mapHeader(DB_FIELDS.length, resp3).replace('*', '\\*') +
    fieldsPattern(DB_FIELDS, resp3)
  const match = new RegExp(
    `^([%*]\\d+\\r\\n)${fieldsPattern(STATS_BEFORE_DBS, resp3)}((?:${database})*)${fieldsPattern(STATS_AFTER_DBS, resp3)}$`,
  ).exec(reply)
  assert.ok(match, reply)

  const databases = [...match[2].matchAll(/db\.(\d+)/g)].map(([, id]) =>
    Number(id),
  )
  assert.strictEqual(
    match[1],
    mapHeader(
      STATS_BEFORE_DBS.length + databases.length + STATS_AFTER_DBS.length,
      resp3,
    ),
  )
  return databases
}

describe(`MEMORY (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection
  let resp3: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    resp3 = await RawRedisConnection.connect('127.0.0.1', port)
    await sendTo(resp3, 'HELLO', '3')
  })

  after(async () => {
    conn.close()
    resp3.close()
    await testRunner.cleanup()
  })

  async function sendTo(
    target: RawRedisConnection,
    ...args: string[]
  ): Promise<string> {
    target.write(commandFrame(...args))
    return (await target.readRawFrame()).toString()
  }

  const send = (...args: string[]) => sendTo(conn, ...args)

  async function usage(...args: string[]): Promise<number> {
    const reply = await send('MEMORY', 'USAGE', ...args)
    assert.match(reply, /^:\d+\r\n$/)
    return Number(reply.slice(1, -2))
  }

  test('an unknown subcommand and a wrong number of arguments', async () => {
    assert.strictEqual(
      await send('MEMORY'),
      "-ERR wrong number of arguments for 'memory' command\r\n",
    )
    assert.strictEqual(await send('MEMORY', 'FOO'), unknownSubcommand('FOO'))
    for (const [subcommand, ...args] of [
      ['USAGE'],
      ['Doctor', 'x'],
      ['MALLOC-STATS', 'x'],
      ['PURGE', 'x'],
      ['STATS', 'x'],
      ['HELP', 'x'],
    ]) {
      assert.strictEqual(
        await send('MEMORY', subcommand, ...args),
        wrongArity(subcommand),
        subcommand,
      )
    }
  })

  test('HELP is an array of status lines', async () => {
    const expected = `*${HELP.length}\r\n${HELP.map(line => `+${line}\r\n`).join('')}`
    assert.strictEqual(await send('MEMORY', 'HELP'), expected)
    assert.strictEqual(await send('memory', 'help'), expected)
  })

  test('PURGE', async () => {
    assert.strictEqual(await send('MEMORY', 'PURGE'), '+OK\r\n')
  })

  test('USAGE checks its options before the key', async () => {
    const key = randomKey()
    await send('SET', key, 'v')
    for (const name of [key, randomKey()]) {
      for (const [options, error] of [
        [['SAMPLES'], SYNTAX_ERROR],
        [['BOGUS'], SYNTAX_ERROR],
        [['BOGUS', '1'], SYNTAX_ERROR],
        [['SAMPLES', '1', 'x'], SYNTAX_ERROR],
        [['SAMPLES', '-1'], SYNTAX_ERROR],
        [['SAMPLES', 'abc'], NOT_AN_INTEGER],
        [['SAMPLES', '1.5'], NOT_AN_INTEGER],
        [['SAMPLES', '9223372036854775808'], NOT_AN_INTEGER],
        // The first bad option is the error.
        [['SAMPLES', 'abc', 'BOGUS'], NOT_AN_INTEGER],
        [['SAMPLES', '-1', 'SAMPLES', 'abc'], SYNTAX_ERROR],
      ] as const) {
        assert.strictEqual(
          await send('MEMORY', 'USAGE', name, ...options),
          error,
          options.join(' '),
        )
      }
    }
  })

  test('USAGE of a missing key is null', async () => {
    const args = ['MEMORY', 'USAGE', randomKey(), 'SAMPLES', '0']
    assert.strictEqual(await send(...args), '$-1\r\n')
    assert.strictEqual(await sendTo(resp3, ...args), '_\r\n')
  })

  test('USAGE is a size for every type', async () => {
    const p = randomKey()
    await send('SET', `${p}:string`, 'v')
    await send('SET', `${p}:int`, '12')
    await send('RPUSH', `${p}:list`, 'a', 'b')
    await send('HSET', `${p}:hash`, 'f', 'v')
    await send('SADD', `${p}:set`, 'a', 'b')
    await send('ZADD', `${p}:zset`, '1', 'a')
    await send('XADD', `${p}:stream`, '*', 'f', 'v')
    for (const type of [
      'string',
      'int',
      'list',
      'hash',
      'set',
      'zset',
      'stream',
    ]) {
      const bytes = await usage(`${p}:${type}`)
      assert.ok(bytes > 0 && bytes < 10_000, `${type}: ${bytes}`)
      await usage(`${p}:${type}`, 'samples', '0', 'SAMPLES', '1')
    }
  })

  test('USAGE grows with the value', async () => {
    const p = randomKey()
    await send('SET', `${p}:short`, 'v')
    await send('SET', `${p}:long`, 'v'.repeat(10_000))
    assert.ok((await usage(`${p}:short`)) < 1000)
    assert.ok((await usage(`${p}:long`)) >= 10_000)

    // A hashtable of 1000 fields, estimated from a few of them.
    const fields = Array.from({ length: 1000 }, (_, i) => [
      `field:${i}`,
      'v'.repeat(100),
    ])
    await send('HSET', `${p}:hash`, ...fields.flat())
    for (const samples of ['5', '0']) {
      const bytes = await usage(`${p}:hash`, 'SAMPLES', samples)
      assert.ok(bytes >= 100_000 && bytes < 400_000, String(bytes))
    }
  })

  test('DOCTOR and MALLOC-STATS are verbatim text', async () => {
    // What DOCTOR says depends on what else the server holds.
    const report = /^(Hi Sam, |Sam, I detected )[^]*\n$/
    const dump =
      /^___ Begin jemalloc statistics ___\n[^]*--- End jemalloc statistics ---\n$/
    for (const [subcommand, text] of [
      ['DOCTOR', report],
      ['MALLOC-STATS', dump],
    ] as const) {
      const resp2 = await send('MEMORY', subcommand)
      const [, length, body] = /^\$(\d+)\r\n([^]*)\r\n$/.exec(resp2) ?? []
      assert.match(body, text)
      assert.strictEqual(Buffer.byteLength(body), Number(length))

      const verbatim = await sendTo(resp3, 'MEMORY', subcommand)
      const [, length3, body3] =
        /^=(\d+)\r\ntxt:([^]*)\r\n$/.exec(verbatim) ?? []
      assert.match(body3, text)
      assert.strictEqual(Buffer.byteLength(body3) + 4, Number(length3))
    }
  })

  test('STATS is a map with an entry per database that has keys', async () => {
    const key = randomKey()
    try {
      for (const db of ['3', '1', '0']) {
        await send('SELECT', db)
        await send('SET', key, 'v')
      }
      for (const [target, isResp3] of [
        [conn, false],
        [resp3, true],
      ] as const) {
        const databases = databasesInStats(
          await sendTo(target, 'MEMORY', 'STATS'),
          isResp3,
        )
        for (const db of [0, 1, 3]) assert.ok(databases.includes(db))
        assert.deepStrictEqual(
          databases,
          [...databases].sort((a, b) => a - b),
        )
      }
    } finally {
      for (const db of ['3', '1', '0']) {
        await send('SELECT', db)
        await send('DEL', key)
      }
    }
  })

  test('MULTI refuses an unknown subcommand from 7.0; 6.2 queues it', async () => {
    assert.strictEqual(await send('MULTI'), '+OK\r\n')
    assert.strictEqual(await send('MEMORY', 'PURGE'), '+QUEUED\r\n')
    assert.strictEqual(
      await send('MEMORY', 'DOCTOR', 'x'),
      redis62 ? '+QUEUED\r\n' : wrongArity('DOCTOR'),
    )
    assert.strictEqual(
      await send('EXEC'),
      redis62
        ? `*2\r\n+OK\r\n${wrongArity('DOCTOR')}`
        : '-EXECABORT Transaction discarded because of previous errors.\r\n',
    )
  })

  test('a script', async () => {
    const script = (body: string) => send('EVAL', body, '0')
    assert.strictEqual(
      await script("return redis.call('MEMORY', 'PURGE')"),
      '+OK\r\n',
    )
    assert.strictEqual(
      await script(`return redis.call('MEMORY', 'USAGE', '${randomKey()}')`),
      '$-1\r\n',
    )
    assert.strictEqual(
      await script("return type(redis.call('MEMORY', 'DOCTOR'))"),
      '$6\r\nstring\r\n',
    )
  })

  test('COMMAND GETKEYS and INFO', async () => {
    assert.strictEqual(
      await send('COMMAND', 'GETKEYS', 'MEMORY', 'USAGE', 'k'),
      '*1\r\n$1\r\nk\r\n',
    )
    assert.strictEqual(
      await send('COMMAND', 'GETKEYS', 'MEMORY', 'DOCTOR'),
      redis62
        ? '-ERR Invalid arguments specified for command\r\n'
        : '-ERR The command has no key arguments\r\n',
    )
    assert.strictEqual(
      await send('COMMAND', 'GETKEYS', 'MEMORY'),
      GETKEYS_WITHOUT_SUBCOMMAND,
    )
    assert.match(
      await send('COMMAND', 'INFO', 'memory'),
      redis62
        ? /^\*1\r\n\*7\r\n\$6\r\nmemory\r\n:-2\r\n\*3\r\n\+readonly\r\n\+random\r\n\+movablekeys\r\n:0\r\n:0\r\n:0\r\n/
        : /^\*1\r\n\*10\r\n\$6\r\nmemory\r\n:-2\r\n\*0\r\n:0\r\n:0\r\n:0\r\n/,
    )
    assert.match(
      await send('COMMAND', 'INFO', 'memory|usage'),
      redis62
        ? /^\*1\r\n(\$-1|\*-1)\r\n$/
        : /^\*1\r\n\*10\r\n\$12\r\nmemory\|usage\r\n:-3\r\n\*1\r\n\+readonly\r\n:2\r\n:2\r\n:1\r\n/,
    )
  })
})

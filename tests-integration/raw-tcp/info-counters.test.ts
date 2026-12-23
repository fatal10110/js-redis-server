import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * What INFO counts, and CONFIG RESETSTAT (#725). The counters are the
 * server's, which other suites use too: each exact count is taken inside one
 * transaction that starts with CONFIG RESETSTAT. Probed on redis-server
 * 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const v7 = activeProfile !== 'redis-6.2'
const redis8 = activeProfile === 'redis-8.0'

describe(`Raw TCP INFO counters (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let connection: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection.close()
    await testRunner.cleanup()
  })

  async function reply(...args: string[]): Promise<string> {
    connection.write(commandFrame(...args))
    return (await connection.readRawFrame()).toString()
  }

  /** EXEC's raw reply for CONFIG RESETSTAT, `commands`, then INFO `section`. */
  async function counted(
    section: string,
    commands: readonly string[][],
  ): Promise<string> {
    assert.strictEqual(await reply('MULTI'), '+OK\r\n')
    for (const command of [
      ['CONFIG', 'RESETSTAT'],
      ...commands,
      ['INFO', section],
    ]) {
      assert.strictEqual(await reply(...command), '+QUEUED\r\n')
    }
    return reply('EXEC')
  }

  function field(text: string, name: string): string | undefined {
    return text
      .split('\r\n')
      .find(line => line.startsWith(`${name}:`))
      ?.slice(name.length + 1)
  }

  /** `calls,rejected_calls,failed_calls` of a command, if it has a line. */
  function calls(text: string, name: string): string | undefined {
    const line = field(text, `cmdstat_${name}`)
    if (line === undefined) return undefined
    const match =
      /^calls=(\d+),usec=\d+,usec_per_call=\d+\.\d\d,rejected_calls=(\d+),failed_calls=(\d+)$/.exec(
        line,
      )
    assert.ok(match, line)
    return match.slice(1).join(',')
  }

  test('keyspace_hits and keyspace_misses count the read lookups', async () => {
    const key = randomKey()
    const missing = randomKey()
    const reads: Array<[string[], number, number]> = [
      [['GET', key], 1, 0],
      [['GET', missing], 0, 1],
      [['MGET', key, missing, key], 2, 1],
      [['EXISTS', key, key, missing], 2, 1],
      [['TYPE', missing], 0, 1],
      [['TTL', key], 1, 0],
      [['LLEN', key], 1, 0],
      [['OBJECT', 'ENCODING', key], 1, 0],
      [['OBJECT', 'ENCODING', missing], 0, 1],
      [['XREAD', 'STREAMS', missing, '0'], 0, 2],
      [['SINTERSTORE', missing, missing, missing], 0, v7 ? 2 : 0],
      [['SORT', missing, 'BY', 'nokey'], 0, 1],
      [['EVAL', "return redis.call('get', KEYS[1])", '1', key], 1, 0],
      [['MEMORY', 'USAGE', key], 0, 0],
      [['EXPIRE', key, '100'], 0, 0],
      [['APPEND', key, 'x'], 0, 0],
      [['SETNX', key, 'x'], 0, 0],
      [['DEL', missing], 0, 0],
    ]
    await reply('SET', key, 'value')
    for (const [command, hits, misses] of reads) {
      const text = await counted('stats', [command])
      assert.deepStrictEqual(
        [field(text, 'keyspace_hits'), field(text, 'keyspace_misses')],
        [String(hits), String(misses)],
        command.join(' '),
      )
    }
    await reply('DEL', key)
  })

  test('SORT counts the keys of its BY and GET patterns', async () => {
    const list = randomKey()
    await reply('RPUSH', list, 'a', 'b')
    await reply('SET', `${list}:v:a`, '1')
    const text = await counted('stats', [
      ['SORT', list, 'BY', `${list}:w:*`, 'GET', '#', 'GET', `${list}:v:*`],
    ])
    assert.strictEqual(field(text, 'keyspace_hits'), '2')
    assert.strictEqual(field(text, 'keyspace_misses'), '3')
    await reply('DEL', list, `${list}:v:a`)
  })

  test('total_commands_processed counts what ran, a script and its calls each', async () => {
    const key = randomKey()
    const none = await counted('stats', [])
    assert.strictEqual(field(none, 'total_commands_processed'), '1')
    assert.strictEqual(field(none, 'total_error_replies'), '0')

    const text = await counted('stats', [
      ['GET', key],
      ['EVAL', "redis.call('ping') return redis.call('ping')", '0'],
    ])
    assert.strictEqual(field(text, 'total_commands_processed'), '5')
  })

  test('expired_keys counts the keys that expired', async () => {
    const key = randomKey()
    const count = async () =>
      Number(field(await reply('INFO', 'stats'), 'expired_keys'))
    // Another suite can reset the counters between two reads: try again.
    let grew = false
    for (let attempt = 0; attempt < 5 && !grew; attempt++) {
      const start = await count()
      await reply('SET', key, 'value', 'PX', '1')
      await new Promise(resolve => setTimeout(resolve, 20))
      assert.strictEqual(await reply('EXISTS', key), ':0\r\n')
      grew = (await count()) > start
    }
    assert.ok(grew)

    // A deadline already past deletes the key; Valkey 8.1+ expires it.
    const text = await counted('stats', [
      ['SET', key, 'value'],
      ['EXPIRE', key, '-1'],
    ])
    assert.strictEqual(
      field(text, 'expired_keys'),
      activeProfile === 'valkey-9.0' ? '1' : '0',
    )
  })

  test('commandstats has a line per command, failed calls included', async () => {
    const key = randomKey()
    const text = await counted('commandstats', [
      ['LPUSH', key, 'a'],
      ['LLEN', key],
      ['GET', key],
      ['GET', `${key}:none`],
      ['EVAL', "return redis.pcall('get', KEYS[1])", '1', key],
      ['EVAL', "redis.pcall('get', KEYS[1]) return 1", '1', key],
      ['SELECT', '99999'],
      ['DEL', key],
    ])
    assert.strictEqual(calls(text, 'lpush'), '1,0,0')
    assert.strictEqual(calls(text, 'llen'), '1,0,0')
    assert.strictEqual(calls(text, 'get'), '4,0,3')
    assert.strictEqual(calls(text, 'eval'), '2,0,1')
    assert.strictEqual(calls(text, 'select'), '1,0,1')
    // The table has subcommands from 7.0.
    assert.strictEqual(
      calls(text, 'config|resetstat'),
      v7 ? '1,0,0' : undefined,
    )
    assert.strictEqual(calls(text, 'config'), v7 ? undefined : '1,0,0')
    assert.strictEqual(calls(text, 'info'), undefined)
  })

  test('a call a script is refused is a rejected call from 7.0', async () => {
    const text = await counted('commandstats', [
      ['EVAL', "redis.pcall('lpush') return 1", '0'],
      ['EVAL', "redis.pcall('subscribe', 'c') return 1", '0'],
      ['EVAL', "redis.pcall('nosuch') return 1", '0'],
    ])
    assert.strictEqual(calls(text, 'eval'), '3,0,0')
    assert.strictEqual(calls(text, 'lpush'), v7 ? '0,1,0' : undefined)
    assert.strictEqual(calls(text, 'subscribe'), v7 ? '0,1,0' : undefined)
    assert.strictEqual(calls(text, 'nosuch'), undefined)
  })

  test('errorstats counts each error once, by its code', async () => {
    const key = randomKey()
    const text = await counted('errorstats', [
      ['LPUSH', key, 'a'],
      ['GET', key],
      ['EVAL', "return redis.call('get', KEYS[1])", '1', key],
      ['EVALSHA', 'f'.repeat(40), '0'],
      ['EVAL', "return redis.error_reply('MYCODE boom')", '0'],
      ['EVAL', "return {err='A:B#c boom'}", '0'],
      ['EVAL', "redis.pcall('nosuch') return 1", '0'],
      ['DEL', key],
    ])
    const lines = [
      '# Errorstats',
      'errorstat_A_B_c:count=1',
      // The refused call from 7.0; the reply of the aborted script on 6.2.
      'errorstat_ERR:count=1',
      'errorstat_MYCODE:count=1',
      'errorstat_NOSCRIPT:count=1',
      'errorstat_WRONGTYPE:count=2',
    ]
    const section = `${lines.join('\r\n')}\r\n`
    assert.ok(text.endsWith(`$${section.length}\r\n${section}\r\n`), text)

    const empty = await counted('errorstats', [])
    assert.ok(empty.endsWith('$14\r\n# Errorstats\r\n\r\n'), empty)
  })

  test('a refused command is an error, a rejected call when it is known', async () => {
    // MULTI does not queue a refused command, but the server runs what it reads
    // at once without another client's commands in between.
    const commands = [
      ['CONFIG', 'RESETSTAT'],
      ['PFADD'],
      ['NOSUCHCOMMAND'],
      ['INFO', 'commandstats'],
      ['INFO', 'errorstats'],
    ]
    connection.write(
      Buffer.concat(commands.map(command => commandFrame(...command))),
    )
    const replies: string[] = []
    for (let i = 0; i < commands.length; i++) {
      replies.push((await connection.readRawFrame()).toString())
    }
    const [, , , commandstats, errorstats] = replies
    assert.strictEqual(calls(commandstats, 'pfadd'), '0,1,0')
    assert.doesNotMatch(commandstats, /nosuchcommand/i)
    assert.strictEqual(
      errorstats,
      '$37\r\n# Errorstats\r\nerrorstat_ERR:count=2\r\n\r\n',
    )
  })

  test('an error inside the array HPERSIST replies counts (Valkey 9.0)', async () => {
    if (activeProfile !== 'valkey-9.0') return
    const key = randomKey()
    const hpersist = ['HPERSIST', key, 'FIELDS', '1', 'f']
    const text = await counted('everything', [['SET', key, 'x'], hpersist])
    await reply('DEL', key)
    assert.match(text, /\*1\r\n-WRONGTYPE /)
    assert.strictEqual(calls(text, 'hpersist'), '1,0,1')
    assert.strictEqual(field(text, 'errorstat_WRONGTYPE'), 'count=1')
    assert.strictEqual(field(text, 'total_error_replies'), '1')
  })

  test('latencystats has the percentiles of each command that ran', async () => {
    const text = await counted('latencystats', [
      ['PING'],
      ['EVAL', "redis.pcall('lpush') return 1", '0'],
    ])
    if (!v7) {
      assert.ok(text.endsWith('$0\r\n\r\n'), text)
      return
    }
    for (const name of ['ping', 'eval', 'config|resetstat']) {
      assert.match(
        field(text, `latency_percentiles_usec_${name}`) ?? '',
        /^p50=\d+\.\d{3},p99=\d+\.\d{3},p99\.9=\d+\.\d{3}$/,
        name,
      )
    }
    assert.doesNotMatch(text, /usec_lpush/)
  })

  test('keysizes counts the keys by size (Redis 8.0)', async () => {
    const key = randomKey()
    const all = ['s0', 's1', 's5', 's1500', 'l', 't', 'z', 'h', 'x'].map(
      name => `${key}:${name}`,
    )
    const [s0, s1, s5, s1500, l, t, z, h, x] = all
    // Other suites have keys too: what these add, in one transaction.
    const text = await counted('keysizes', [
      ['INFO', 'keysizes'],
      ['SET', s0, ''],
      ['SET', s1, 'x'],
      ['SET', s5, '12345'],
      ['SET', s1500, 'x'.repeat(1500)],
      ['RPUSH', l, '1', '2', '3', '4', '5'],
      ['SADD', t, '1', '2', '3'],
      ['ZADD', z, '1', 'a', '2', 'b'],
      ['HSET', h, 'a', '1'],
      ['XADD', x, '*', 'a', 'b'],
    ])
    await reply('DEL', ...all)
    if (!redis8) {
      assert.ok(text.endsWith('$0\r\n\r\n'), text)
      return
    }

    const [, before, after] = text.split('# Keysizes\r\n')
    const bins = (section: string, name: string) =>
      new Map(
        (field(section, `db0_distrib_${name}`) ?? '')
          .split(',')
          .filter(bin => bin !== '')
          .map(bin => {
            const [size, count] = bin.split('=')
            return [size, BigInt(count)] as const
          }),
      )
    // Real 8.0.0's bins can go below zero after other suites' commands, which
    // prints as 2^64 - n, and one that is back to zero is not printed.
    const added = (name: string) => {
      const old = bins(before, name)
      const now = bins(after, name)
      const changes: Record<string, number> = {}
      for (const size of new Set([...old.keys(), ...now.keys()])) {
        const change = (now.get(size) ?? 0n) - (old.get(size) ?? 0n)
        if (change !== 0n) changes[size] = Number(BigInt.asIntN(64, change))
      }
      return changes
    }
    assert.deepStrictEqual(added('strings_sizes'), {
      0: 1,
      1: 1,
      4: 1,
      '1K': 1,
    })
    assert.deepStrictEqual(added('lists_items'), { 4: 1 })
    assert.deepStrictEqual(added('sets_items'), { 2: 1 })
    assert.deepStrictEqual(added('zsets_items'), { 2: 1 })
    assert.deepStrictEqual(added('hashes_items'), { 1: 1 })
    assert.doesNotMatch(after, /stream/)
  })
})

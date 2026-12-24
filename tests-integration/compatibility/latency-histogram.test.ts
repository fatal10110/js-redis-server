import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection, respText } from '../raw-tcp/raw-connection'

/**
 * `latency-monitor-threshold` and LATENCY HISTOGRAM (#916). The real
 * containers are shared: what sets a parameter or counts calls runs in a
 * transaction, which ends with the defaults. Probed on redis-server 6.2.14,
 * 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const v7 = activeProfile !== 'redis-6.2'
const valkey = activeProfile.startsWith('valkey')

const THRESHOLD = 'latency-monitor-threshold'
const LLONG_MAX = '9223372036854775807'

const bulk = (text: string) => `$${text.length}\r\n${text}\r\n`

/** The highest microsecond of each step of the histogram's log iterator. */
const STEPS = Array.from({ length: 21 }, (_, i) => {
  const nanos = 1024 * 2 ** i
  return Math.floor(Math.min(nanos + nanos / 128, 2 ** 30) / 1000 - 0.001)
})

/**
 * `reply` with the buckets of each histogram, which differ from run to run,
 * replaced by `<buckets>` once they are found to add up to its calls.
 */
function maskBuckets(reply: string): string {
  return reply.replace(
    /:(\d+)\r\n\$14\r\nhistogram_usec\r\n([*%])(\d+)\r\n((?::\d+\r\n)+)/g,
    (text, calls, type, size, numbers) => {
      const flat = [...numbers.matchAll(/\d+/g)].map(Number)
      const usecs = flat.filter((_, i) => i % 2 === 0)
      const counts = flat.filter((_, i) => i % 2 === 1)
      const grows = (list: number[]) =>
        list.every((n, i) => n > (list[i - 1] ?? 0))
      assert.strictEqual(flat.length, type === '%' ? size * 2 : +size, text)
      assert.strictEqual(counts.length, usecs.length, text)
      assert.ok(grows(usecs) && grows(counts), text)
      assert.ok(
        usecs.every(usec => STEPS.includes(usec)),
        text,
      )
      assert.strictEqual(counts.at(-1), Number(calls), text)
      return `:${calls}\r\n<buckets>`
    },
  )
}

/** A histogram in a RESP2 reply, as {@link maskBuckets} leaves it. */
const entry = (name: string, calls: number) =>
  `${bulk(name)}*4\r\n${bulk('calls')}:${calls}\r\n<buckets>`
const entry3 = (name: string, calls: number) =>
  `${bulk(name)}%2\r\n${bulk('calls')}:${calls}\r\n<buckets>`

describe(`${THRESHOLD} and LATENCY HISTOGRAM (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  async function queue(
    target: RawRedisConnection,
    commands: string[][],
  ): Promise<void> {
    assert.strictEqual(await sendTo(target, 'MULTI'), '+OK\r\n')
    for (const command of commands) {
      assert.strictEqual(await sendTo(target, ...command), '+QUEUED\r\n')
    }
  }

  /** What EXEC replies to `commands`, its buckets masked. */
  async function transaction(
    target: RawRedisConnection,
    ...commands: string[][]
  ): Promise<string> {
    await queue(target, commands)
    const reply = maskBuckets(await sendTo(target, 'EXEC'))
    const header = `*${commands.length}\r\n`
    assert.ok(reply.startsWith(header), reply)
    return reply.slice(header.length)
  }

  describe(`CONFIG ${THRESHOLD}`, () => {
    const get = ['CONFIG', 'GET', THRESHOLD]
    const set = (value: string) => ['CONFIG', 'SET', THRESHOLD, value]
    const refusal = (value: string, detail: string) =>
      v7
        ? `-ERR CONFIG SET failed (possibly related to argument '${THRESHOLD}') - ${detail}\r\n`
        : `-ERR Invalid argument '${value}' for CONFIG SET '${THRESHOLD}' - ${detail}\r\n`

    test('is 0 by default and replies what was set', async () => {
      const pair = (value: string) => bulk(THRESHOLD) + bulk(value)
      assert.strictEqual(await transaction(conn, get), `*2\r\n${pair('0')}`)
      assert.strictEqual(await transaction(resp3, get), `%1\r\n${pair('0')}`)
      // Valkey 9.0 overflows on the highest and takes every command for a spike.
      const replies = await transaction(
        conn,
        ...[set('1000000'), get, set(LLONG_MAX), get, set('0')],
        ['LATENCY', 'RESET'],
      )
      assert.strictEqual(
        replies.replace(/:\d+\r\n$/, ''),
        `+OK\r\n*2\r\n${pair('1000000')}+OK\r\n*2\r\n${pair(LLONG_MAX)}+OK\r\n`,
      )
    })

    test('refuses what is not a positive integer', async () => {
      for (const value of [
        ...['abc', '', '1.5', '1k', '+5', '05', '0x5', '-0'],
        '9223372036854775808',
      ]) {
        assert.strictEqual(
          await send(...set(value)),
          refusal(value, "argument couldn't be parsed into an integer"),
        )
      }
      assert.strictEqual(
        await send(...set('-1')),
        refusal('-1', `argument must be between 0 and ${LLONG_MAX} inclusive`),
      )
    })

    test('LATENCY DOCTOR has seen no spike once it is set', async () => {
      const report = valkey
        ? 'No latency spike was observed during the lifetime of this Valkey instance, not in the slightest bit.\n'
        : 'Dave, no latency spike was observed during the lifetime of this Redis instance, not in the slightest bit. I honestly think you ought to sit down calmly, take a stress pill, and think things over.\n'
      const commands = [set('1000000'), ['LATENCY', 'DOCTOR'], set('0')]
      assert.strictEqual(
        await transaction(conn, ...commands),
        `+OK\r\n${bulk(report)}+OK\r\n`,
      )
      assert.strictEqual(
        await transaction(resp3, ...commands),
        `+OK\r\n=${report.length + 4}\r\ntxt:${report}\r\n+OK\r\n`,
      )
      assert.match(await send('LATENCY', 'DOCTOR'), /monitoring is disabled/)
    })
  })

  describe('LATENCY HISTOGRAM', { skip: !v7 }, () => {
    const histogram = (...names: string[]) => ['LATENCY', 'HISTOGRAM', ...names]
    const resetStat = ['CONFIG', 'RESETSTAT']

    test('replies the calls of a command and their buckets', async () => {
      const commands = [resetStat, ['PING'], ['PING'], histogram('PiNg')]
      assert.strictEqual(
        await transaction(conn, ...commands),
        `+OK\r\n+PONG\r\n+PONG\r\n*2\r\n${entry('ping', 2)}`,
      )
      assert.strictEqual(
        await transaction(resp3, ...commands),
        `+OK\r\n+PONG\r\n+PONG\r\n%1\r\n${entry3('ping', 2)}`,
      )
    })

    test('replies in the order asked, a name asked twice twice', async () => {
      const names = ['ping', 'nosuch', 'echo', 'PING', 'get']
      const commands = [resetStat, ['PING'], ['ECHO', 'a'], histogram(...names)]
      assert.strictEqual(
        await transaction(conn, ...commands),
        `+OK\r\n+PONG\r\n${bulk('a')}*6\r\n${entry('ping', 1)}${entry('echo', 1)}${entry('ping', 1)}`,
      )
      assert.strictEqual(
        await transaction(resp3, ...commands),
        `+OK\r\n+PONG\r\n${bulk('a')}%3\r\n${entry3('ping', 1)}${entry3('echo', 1)}${entry3('ping', 1)}`,
      )
    })

    test('skips a name without samples or that is none', async () => {
      const names = [
        ...['nosuch', '', '|', '|get', 'ping|', 'ping|x', 'config|'],
        ...['config|nosuch', 'config|resetstat|x', 'config|get', 'get'],
      ]
      const commands = [resetStat, ['PING'], histogram(...names)]
      assert.strictEqual(
        await transaction(conn, ...commands),
        '+OK\r\n+PONG\r\n*0\r\n',
      )
      assert.strictEqual(
        await transaction(resp3, ...commands),
        '+OK\r\n+PONG\r\n%0\r\n',
      )
    })

    test('a container stands for its subcommands', async () => {
      assert.strictEqual(
        await transaction(
          conn,
          resetStat,
          ['COMMAND', 'GETKEYS', 'GET', 'a'],
          ['COMMAND', 'INFO', 'nosuch'],
          histogram('command|getkeys'),
          histogram('COMMAND|Info'),
          histogram('config'),
        ).then(reply => reply.slice(reply.indexOf('*2\r\n$15'))),
        `*2\r\n${entry('command|getkeys', 1)}*2\r\n${entry('command|info', 1)}*2\r\n${entry('config|resetstat', 1)}`,
      )

      await queue(conn, [
        resetStat,
        ['CONFIG', 'GET', 'port'],
        histogram('config'),
      ])
      assert.deepStrictEqual(await namesInLastReply(), [
        'config|get',
        'config|resetstat',
      ])
    })

    test('without names it replies every command, but not itself', async () => {
      await queue(conn, [resetStat, ['PING'], histogram()])
      assert.deepStrictEqual(await namesInLastReply(), [
        'config|resetstat',
        'ping',
      ])

      await queue(conn, [resetStat, histogram(), histogram()])
      assert.deepStrictEqual(await namesInLastReply(), [
        'config|resetstat',
        'latency|histogram',
      ])
    })

    /** Sends EXEC, and sorts: hash tables order the subcommands. */
    async function namesInLastReply(): Promise<string[]> {
      conn.write(commandFrame('EXEC'))
      const replies = (await conn.readFrame()) as unknown[][]
      return replies
        .at(-1)!
        .filter((_, i) => i % 2 === 0)
        .map(respText)
        .sort()
    }

    test('counts failed calls and those of a script', async () => {
      const key = randomKey()
      assert.strictEqual(
        await transaction(
          conn,
          resetStat,
          ['SET', key, 'v'],
          ['LPUSH', key, 'a'],
          ['EVAL', "redis.call('GET', KEYS[1]) return 'x'", '1', key],
          ['UNLINK', key],
          histogram('lpush', 'get', 'eval'),
        ),
        '+OK\r\n+OK\r\n' +
          '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n' +
          `${bulk('x')}:1\r\n*6\r\n${entry('lpush', 1)}${entry('get', 1)}${entry('eval', 1)}`,
      )
    })

    test('latency-tracking no records nothing, but keeps it', async () => {
      const tracking = (value: string) => [
        ...['CONFIG', 'SET', 'latency-tracking', value],
      ]
      assert.strictEqual(
        await transaction(
          conn,
          resetStat,
          ['PING'],
          tracking('no'),
          ['PING'],
          ['ECHO', 'a'],
          histogram('ping', 'echo', 'config|set'),
          tracking('yes'),
        ),
        `+OK\r\n+PONG\r\n+OK\r\n+PONG\r\n${bulk('a')}*2\r\n${entry('ping', 1)}+OK\r\n`,
      )
    })
  })
})

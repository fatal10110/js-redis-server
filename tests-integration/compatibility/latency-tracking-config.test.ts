import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { latencyBucket } from '../../src/state/server-stats'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * `latency-tracking` and `latency-tracking-info-percentiles`, and the INFO
 * latencystats section that follows them (#861). The real containers are
 * shared: every accepted CONFIG SET runs in a transaction that ends with the
 * defaults. Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()
const v7 = activeProfile !== 'redis-6.2'

const TRACKING = 'latency-tracking'
const PERCENTILES = 'latency-tracking-info-percentiles'
const RESTORE = [
  ['CONFIG', 'SET', TRACKING, 'yes'],
  ['CONFIG', 'SET', PERCENTILES, '50 99 99.9'],
]

const bulk = (text: string) => `$${text.length}\r\n${text}\r\n`
const pair = (name: string, value: string) =>
  `*2\r\n${bulk(name)}${bulk(value)}`
const failed = (name: string, detail: string) =>
  `-ERR CONFIG SET failed (possibly related to argument '${name}') - ${detail}\r\n`

const NOT_BOOL = "argument must be 'yes' or 'no'"
const INVALID = `Invalid ${PERCENTILES} parameters`
const OUT_OF_RANGE = `${PERCENTILES} parameters should sit between [0.0,100.0]`

/** The raw replies in a RESP2 array of errors, simple and bulk strings. */
function elements(text: string): string[] {
  const end = (from: number): number => {
    const next = text.indexOf('\r\n', from) + 2
    const size = Number(text.slice(from + 1, next - 2))
    if (text[from] === '$') return next + size + 2
    let to = next
    if (text[from] === '*') {
      for (let i = 0; i < size; i++) to = end(to)
    }
    return to
  }
  assert.match(text, /^\*\d+\r\n/)
  const replies: string[] = []
  for (let at = text.indexOf('\r\n') + 2; at < text.length; at = end(at)) {
    replies.push(text.slice(at, end(at)))
  }
  return replies
}

/** The value of each `latency_percentiles_usec_<command>` line. */
function latencies(info: string): Map<string, string> {
  return new Map(
    [...info.matchAll(/^latency_percentiles_usec_(.+?):(.*)\r$/gm)].map(
      match => [match[1], match[2]],
    ),
  )
}

describe(`CONFIG latency-tracking (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  /** The replies to `commands`, run in one transaction before RESTORE. */
  async function transaction(...commands: string[][]): Promise<string[]> {
    assert.strictEqual(await reply('MULTI'), '+OK\r\n')
    for (const command of [...commands, ...RESTORE]) {
      assert.strictEqual(await reply(...command), '+QUEUED\r\n')
    }
    const replies = elements(await reply('EXEC'))
    assert.deepStrictEqual(replies.splice(commands.length), [
      '+OK\r\n',
      '+OK\r\n',
    ])
    return replies
  }

  test('Redis 6.2 has neither parameter', { skip: v7 }, async () => {
    for (const name of [TRACKING, PERCENTILES]) {
      assert.strictEqual(await reply('CONFIG', 'GET', name), '*0\r\n')
      assert.strictEqual(
        await reply('CONFIG', 'SET', name, 'yes'),
        `-ERR Unsupported CONFIG parameter: ${name}\r\n`,
      )
    }
    assert.strictEqual(await reply('INFO', 'latencystats'), bulk(''))
  })

  test('CONFIG GET replies the defaults', { skip: !v7 }, async () => {
    const [tracking, upper, percentiles] = await transaction(
      ['CONFIG', 'GET', TRACKING],
      ['CONFIG', 'GET', TRACKING.toUpperCase()],
      ['CONFIG', 'GET', PERCENTILES],
    )
    assert.strictEqual(tracking, pair(TRACKING, 'yes'))
    assert.strictEqual(upper, pair(TRACKING.toUpperCase(), 'yes'))
    assert.strictEqual(percentiles, pair(PERCENTILES, '50 99 99.9'))
  })

  test('CONFIG SET refuses a bad value', { skip: !v7 }, async () => {
    const rows: Array<[args: string[], error: string]> = [
      [[TRACKING, 'maybe'], failed(TRACKING, NOT_BOOL)],
      [[TRACKING, ''], failed(TRACKING, NOT_BOOL)],
      ...['101', '-1', 'inf', '100.0000001', '50 101 abc'].map(
        (value): [string[], string] => [
          [PERCENTILES, value],
          failed(PERCENTILES, OUT_OF_RANGE),
        ],
      ),
      ...[
        ...['abc', '50 abc', 'abc 101', 'nan', '1e-400', '1e400'],
        ...[' 50 ', '50  99', '50 99 ', ' ', '\t50', '50\t99', '"50"'],
      ].map((value): [string[], string] => [
        [PERCENTILES, value],
        failed(PERCENTILES, INVALID),
      ]),
      [[PERCENTILES.toUpperCase(), 'abc'], failed(PERCENTILES, INVALID)],
      [
        [TRACKING, 'yes', TRACKING, 'yes'],
        failed(TRACKING, 'duplicate parameter'),
      ],
      [[TRACKING, 'yes', PERCENTILES], '-ERR syntax error\r\n'],
    ]
    for (const [args, error] of rows) {
      assert.strictEqual(
        await reply('CONFIG', 'SET', ...args),
        error,
        JSON.stringify(args),
      )
    }

    // One bad pair fails the others with it.
    assert.deepStrictEqual(
      await transaction(
        ['CONFIG', 'SET', TRACKING, 'no', PERCENTILES, '101'],
        ['CONFIG', 'GET', TRACKING],
      ),
      [failed(PERCENTILES, OUT_OF_RANGE), pair(TRACKING, 'yes')],
    )
  })

  test('CONFIG GET formats what was set', { skip: !v7 }, async () => {
    const rows: Array<[name: string, value: string, reported: string]> = [
      [TRACKING, 'NO', 'no'],
      [PERCENTILES, '', ''],
      [PERCENTILES, '100 0 50.55 1e1 50 50', '100 0 50.55 10 50 50'],
      [
        PERCENTILES,
        '99.999 33.3333333 0.1234567 99.9999999',
        '99.999 33.333333 0.123457 100',
      ],
      [PERCENTILES, '+5 -0 1e-7 .5 5. 050', '5 -0 0 0.5 5 50'],
      // C rounds a tie to even.
      [PERCENTILES, '0.0078125 0.0234375', '0.007812 0.023438'],
    ]
    for (const [name, value, reported] of rows) {
      assert.deepStrictEqual(
        await transaction(
          ['CONFIG', 'SET', name, value],
          ['CONFIG', 'GET', name],
        ),
        ['+OK\r\n', pair(name, reported)],
        value,
      )
    }

    // Valkey 8.1 stopped reading hex floats.
    assert.deepStrictEqual(
      await transaction(
        ['CONFIG', 'SET', PERCENTILES, '0x10'],
        ['CONFIG', 'GET', PERCENTILES],
      ),
      activeProfile === 'valkey-9.0'
        ? [failed(PERCENTILES, INVALID), pair(PERCENTILES, '50 99 99.9')]
        : ['+OK\r\n', pair(PERCENTILES, '16')],
    )
  })

  test('INFO latencystats has the percentiles set', { skip: !v7 }, async () => {
    const [, , , some, , none] = await transaction(
      ['CONFIG', 'RESETSTAT'],
      ['PING'],
      ['CONFIG', 'SET', PERCENTILES, '99.999 -0 33.3333333 100'],
      ['INFO', 'latencystats'],
      ['CONFIG', 'SET', PERCENTILES, ''],
      ['INFO', 'latencystats'],
    )
    const [, lowest, highest] =
      /^p99\.999=\d+\.\d{3},p-0=(\d+\.\d{3}),p33\.333333=(\d+\.\d{3}),p100=\2$/.exec(
        latencies(some).get('ping') ?? '',
      ) ?? assert.fail(some)
    // One call: p0 is the lowest value of its bucket, the others the highest,
    // which differ from 256 ns on.
    assert.strictEqual(
      (latencyBucket(Number(lowest)) / 1000).toFixed(3),
      highest,
    )
    assert.ok(Number(lowest) < Number(highest) || Number(highest) < 0.256, some)

    assert.strictEqual(latencies(none).get('ping'), '')
  })

  test('latency-tracking no hides and stops them', { skip: !v7 }, async () => {
    const [, , , , off, , on] = await transaction(
      ['CONFIG', 'RESETSTAT'],
      ['ECHO', 'before'],
      ['CONFIG', 'SET', TRACKING, 'no'],
      ['PING'],
      ['INFO', 'latencystats'],
      ['CONFIG', 'SET', TRACKING, 'yes'],
      ['INFO', 'latencystats'],
    )
    assert.strictEqual(off, bulk('# Latencystats\r\n'))
    assert.deepStrictEqual([...latencies(on).keys()].sort(), [
      'config|resetstat',
      'config|set',
      'echo',
    ])
  })
})

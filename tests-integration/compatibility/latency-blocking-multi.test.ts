import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection, respText } from '../raw-tcp/raw-connection'

/**
 * The latency of blocking commands that find nothing (#965). EXEC never blocks
 * them, so they are calls like any other. One that blocked until its timeout
 * has no latency before 7.2. Probed on redis-server 7.0.15, 7.2.4, 7.4.4, 8.0.0
 * and valkey-server 8.0.0, 9.0.0; 6.2 has no latency statistics.
 */
const testRunner = new TestRunner()
const skip = activeProfile === 'redis-6.2'
const NAMES = ['blpop', 'brpop', 'xread', 'blmove', 'bzpopmin', 'wait']
const resetStat = ['CONFIG', 'RESETSTAT']

describe(`latency of blocking commands (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  /** Sends the commands at once and gives back their replies. */
  async function pipeline(...commands: string[][]): Promise<unknown[]> {
    conn.write(Buffer.concat(commands.map(args => commandFrame(...args))))
    const replies: unknown[] = []
    for (let i = 0; i < commands.length; i++) {
      replies.push(await conn.readFrame())
    }
    return replies
  }

  /** The calls LATENCY HISTOGRAM has, by command. */
  function histogramCalls(reply: unknown): Record<string, number> {
    const calls: Record<string, number> = {}
    const entries = reply as unknown[]
    for (let i = 0; i < entries.length; i += 2) {
      const [, count] = entries[i + 1] as unknown[]
      calls[respText(entries[i])] = Number(count)
    }
    return calls
  }

  /** The commands INFO latencystats has, sorted. */
  const latencyStats = (reply: unknown) =>
    [...respText(reply).matchAll(/^latency_percentiles_usec_([^:]+):/gm)]
      .map(([, name]) => name)
      .sort()

  test('one that finds nothing in EXEC is a call', { skip }, async () => {
    const key = randomKey()
    const replies = await pipeline(
      ['MULTI'],
      resetStat,
      ['BLPOP', key, '1'],
      ['BRPOP', key, '1'],
      ['XREAD', 'BLOCK', '10', 'STREAMS', key, '0'],
      ['BLMOVE', key, key, 'LEFT', 'LEFT', '1'],
      ['BZPOPMIN', key, '1'],
      ['WAIT', '1', '10'],
      ['LATENCY', 'HISTOGRAM', ...NAMES],
      ['INFO', 'latencystats'],
      ['EXEC'],
    )
    const results = replies.at(-1) as unknown[]
    assert.deepStrictEqual(
      histogramCalls(results[7]),
      Object.fromEntries(NAMES.map(name => [name, 1])),
    )
    assert.deepStrictEqual(
      latencyStats(results[8]),
      [...NAMES, 'config|resetstat', 'latency|histogram'].sort(),
    )
  })

  test('one that blocked until its timeout', { skip }, async () => {
    const [, , , histogram, info] = await pipeline(
      resetStat,
      ['BLPOP', randomKey(), '0.01'],
      ['WAIT', '1', '10'],
      ['LATENCY', 'HISTOGRAM', 'blpop', 'wait'],
      ['INFO', 'latencystats'],
    )
    const counted = activeProfile === 'redis-7.0' ? [] : ['blpop', 'wait']
    assert.deepStrictEqual(
      histogramCalls(histogram),
      Object.fromEntries(counted.map(name => [name, 1])),
    )
    assert.deepStrictEqual(
      latencyStats(info).filter(name => NAMES.includes(name)),
      counted,
    )
  })
})

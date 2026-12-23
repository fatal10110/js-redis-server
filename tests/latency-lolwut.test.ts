import assert from 'node:assert'
import { describe, test } from 'node:test'
import type { CompatibilitySpec } from '../src/core/compatibility'
import { formatTwoDecimals } from '../src/core/double-format'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  encodeRedisValue,
} from '../src/internal'

// LATENCY (#337) and LOLWUT (#338) on versions that have no preset. The
// presets are in tests-integration/compatibility/latency-lolwut.test.ts.

function connect(compatibility: CompatibilitySpec): ClientSession {
  const server = new RedisServerState({ databaseCount: 16, compatibility })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  return new ClientSession({ server, executor })
}

async function run(session: ClientSession, ...args: string[]) {
  const [name, ...rest] = args.map(arg => Buffer.from(arg))
  const result = await session.execute(name.toString(), rest)
  return encodeRedisValue(result.value).toString()
}

describe('LATENCY and LOLWUT', () => {
  // valkey@7.2.4 latency.c:227, lolwut.c:46.
  test('Valkey 7.2 still says Redis', async () => {
    const session = connect({ flavor: 'valkey', version: '7.2.4' })
    assert.match(
      await run(session, 'LATENCY', 'DOCTOR'),
      /^\$288\r\n[^]*this Redis instance[^]*https:\/\/redis\.io\/topics\/latency-monitor\.\n\r\n$/,
    )
    assert.strictEqual(
      await run(session, 'LOLWUT'),
      '$17\r\nRedis ver. 7.2.4\n\r\n',
    )
  })

  // Probed: valkey-server 8.1.0.
  test('Valkey 8.1 says Redis in LOLWUT only', async () => {
    const session = connect({ flavor: 'valkey', version: '8.1.0' })
    assert.match(
      await run(session, 'LATENCY', 'DOCTOR'),
      /^\$180\r\n[^]*this Valkey instance[^]*enable it\.\n\r\n$/,
    )
    for (const args of [[], ['VERSION', '9', '1', '1', '0', '0']]) {
      assert.strictEqual(
        await run(session, 'LOLWUT', ...args),
        '$17\r\nRedis ver. 8.1.0\n\r\n',
      )
    }
  })

  // The poems and their lengths are replies of redis-server 8.0.6; 8.0.1 and
  // 8.4.0 were probed too.
  test('LOLWUT 8 came in Redis 8.0.2, signed from 8.4', async () => {
    const before = connect({ flavor: 'redis', version: '8.0.1' })
    for (const args of [[], ['IT'], ['VERSION', '8']]) {
      assert.strictEqual(
        await run(before, 'LOLWUT', ...args),
        '$17\r\nRedis ver. 8.0.1\n\r\n',
      )
    }

    for (const [version, english, italian, end] of [
      ['8.0.2', 948, 1007, '\n\n'],
      ['8.0.6', 948, 1007, '\n\n'],
      ['8.4.0', 964, 1023, ' Redis ver. 8.4.0\n'],
    ] as const) {
      const session = connect({ flavor: 'redis', version })
      for (const [args, start] of [
        [[], `$${english}\r\n TILL HE MOVED   HIS FINGERS   SLOWLY \n`],
        [['bogus'], `$${english}\r\n TILL HE `],
        [['VERSION', '8', 'EN', 'x'], `$${english}\r\n TILL HE `],
        [['it', 'x'], `$${italian}\r\n LA TESTA   PREMUTA    SULLA SPALLA  \n`],
        [['VERSION', '8', 'IT'], `$${italian}\r\n LA TESTA `],
      ] as const) {
        const reply = await run(session, 'LOLWUT', ...args)
        assert.ok(reply.startsWith(start), reply)
        assert.ok(
          reply.endsWith(
            `\n\nUse: LOLWUT IT for the original Italian output.${end}\r\n`,
          ),
          reply,
        )
      }
      for (const other of ['7', '9', '80']) {
        assert.strictEqual(
          await run(session, 'LOLWUT', 'VERSION', other),
          `$17\r\nRedis ver. ${version}\n\r\n`,
        )
      }
    }
  })

  test("formatTwoDecimals is C's %.2f", () => {
    for (const [value, text] of [
      [0.125, '0.12'],
      [0.375, '0.38'],
      [-0.125, '-0.12'],
      [-0.7, '-0.70'],
      [-0, '-0.00'],
      [Math.fround(1e30), '1000000015047466219876688855040.00'],
      [-Infinity, '-inf'],
    ] as const) {
      assert.strictEqual(formatTwoDecimals(value), text)
    }
  })
})

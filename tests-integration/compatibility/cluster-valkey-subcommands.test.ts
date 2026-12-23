import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * What a standalone server shows of Valkey's cluster-mode additions (#652):
 * COMMAND INFO of CLUSTER SLOT-STATS (8.0), FLUSHSLOT and REPLICATE NO ONE
 * (9.0), and the parameter `cluster-slot-stats-enabled` (8.0). Their replies on
 * a cluster are in tests/cluster-slot-stats.test.ts and
 * tests/cluster-valkey9-subcommands.test.ts.
 */
const testRunner = new TestRunner()
const valkey9 = activeProfile === 'valkey-9.0'
const valkey = valkey9 || activeProfile === 'valkey-8.0'
const PARAMETER = 'cluster-slot-stats-enabled'

const bulk = (value: string) => `$${value.length}\r\n${value}\r\n`
const statuses = (items: string[]) =>
  `*${items.length}\r\n${items.map(item => `+${item}\r\n`).join('')}`
const bulks = (items: string[]) =>
  `*${items.length}\r\n${items.map(bulk).join('')}`

function entry(
  name: string,
  arity: number,
  flags: string[],
  categories: string[],
  tips: string[],
): string {
  return (
    `*1\r\n*10\r\n${bulk(name)}:${arity}\r\n${statuses(flags)}` +
    `:0\r\n:0\r\n:0\r\n${statuses(categories)}${bulks(tips)}*0\r\n*0\r\n`
  )
}

describe(`Valkey cluster subcommands (${testRunner.getBackendName()}, ${activeProfile})`, () => {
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

  test('COMMAND INFO', { skip: !valkey }, async () => {
    assert.strictEqual(
      await reply('COMMAND', 'INFO', 'cluster|slot-stats'),
      entry(
        'cluster|slot-stats',
        -4,
        ['loading', 'stale'],
        ['@slow'],
        ['nondeterministic_output', 'request_policy:all_shards'],
      ),
    )
    assert.strictEqual(
      await reply('COMMAND', 'INFO', 'cluster|flushslot'),
      valkey9
        ? entry(
            'cluster|flushslot',
            -3,
            ['write', 'admin', 'no_async_loading'],
            ['@keyspace', '@write', '@admin', '@slow', '@dangerous'],
            [],
          )
        : '*1\r\n$-1\r\n',
    )
  })

  test('COMMAND INFO cluster|replicate', { skip: !valkey9 }, async () => {
    assert.strictEqual(
      await reply('COMMAND', 'INFO', 'cluster|replicate'),
      entry(
        'cluster|replicate',
        -3,
        ['admin', 'stale', 'no_async_loading'],
        ['@admin', '@slow', '@dangerous'],
        [],
      ),
    )
  })

  // The read-only check goes by the subcommand's own flags, not its container's.
  test(
    'writes of a read-only script',
    { skip: activeProfile === 'redis-6.2' },
    async () => {
      const call = (args: string) =>
        reply('EVAL_RO', `return redis.pcall(${args})`, '0')
      const refused =
        '-ERR Write commands are not allowed from read-only scripts.\r\n'
      assert.strictEqual(await call("'xgroup','destroy','k','g'"), refused)
      assert.match(await call("'xgroup','help'"), /^\*17\r\n\+XGROUP /)
      if (valkey9) {
        assert.strictEqual(await call("'cluster','flushslot','x'"), refused)
      }
    },
  )

  test(`CONFIG ${PARAMETER}`, async () => {
    if (!valkey) {
      assert.strictEqual(await reply('CONFIG', 'GET', PARAMETER), '*0\r\n')
      assert.match(await reply('CONFIG', 'SET', PARAMETER, 'no'), /^-ERR /)
      return
    }

    // The real containers are shared and keep CONFIG state.
    const before = await reply('CONFIG', 'GET', PARAMETER)
    try {
      for (const value of ['yes', 'no']) {
        assert.strictEqual(
          await reply('CONFIG', 'SET', PARAMETER, value),
          '+OK\r\n',
        )
        assert.strictEqual(
          await reply('CONFIG', 'GET', PARAMETER),
          bulks([PARAMETER, value]),
        )
      }
      assert.strictEqual(
        await reply('CONFIG', 'SET', PARAMETER, 'maybe'),
        `-ERR CONFIG SET failed (possibly related to argument '${PARAMETER}') - argument must be 'yes' or 'no'\r\n`,
      )
    } finally {
      const value = before.includes('$3\r\nyes') ? 'yes' : 'no'
      await reply('CONFIG', 'SET', PARAMETER, value)
    }
  })
})

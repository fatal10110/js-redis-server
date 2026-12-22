import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
} from '../src/internal'

/**
 * MONITOR shows an EXEC refused with NOAUTH, as `execCommandAbort` feeds it
 * (redis@7.0.15:src/multi.c:136-146), and no other refused command. On Valkey
 * 9.0 the refusal of `EXEC x` comes before its arity check (#649).
 */
describe('MONITOR: commands refused with NOAUTH', () => {
  for (const compatibility of [
    'redis-6.2',
    'redis-8.0',
    'valkey-8.0',
    'valkey-9.0',
  ] as const) {
    test(`${compatibility}: only EXEC is fed, once`, async () => {
      const server = new RedisServerState({ compatibility, requirepass: 'pw' })
      const executor = createRedisCommandExecutor({ compatibility })
      const session = new ClientSession({ server, executor })
      const fed: string[] = []
      server.monitorFeed.subscribe(event =>
        fed.push([event.command, ...event.args].join(' ')),
      )

      for (const line of ['get a', 'get', 'foo', 'exec', 'exec x']) {
        const [name, ...args] = line.split(' ')
        const { value } = await session.execute(
          name,
          args.map(arg => Buffer.from(arg)),
        )
        assert.strictEqual(value.kind, 'error', line)
      }

      assert.deepStrictEqual(fed, ['exec', 'exec x'])
    })
  }
})

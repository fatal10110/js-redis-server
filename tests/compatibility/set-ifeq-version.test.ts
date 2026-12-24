import { describe, test } from 'node:test'
import assert from 'node:assert'

import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  encodeRedisValue,
} from '../../src/internal'

/**
 * SET ... IFEQ came with Valkey 8.1.0, which has no preset (#871). Probed on
 * valkey-server 8.0.0, 8.1.0 and 9.0.0, and redis-server 8.0.0.
 */
describe('SET IFEQ by server version', () => {
  for (const [flavor, version, reply] of [
    ['valkey', '8.0.0', '-ERR syntax error\r\n'],
    ['valkey', '8.1.0', '+OK\r\n'],
    ['valkey', '9.0.0', '+OK\r\n'],
    ['redis', '8.0.0', '-ERR syntax error\r\n'],
  ] as const) {
    test(`${flavor} ${version}`, async () => {
      const server = new RedisServerState({
        compatibility: { flavor, version },
        databaseCount: 16,
      })
      const session = new ClientSession({
        server,
        executor: createRedisCommandExecutor({ compatibility: server.profile }),
      })
      const run = async (...args: string[]) => {
        const result = await session.execute(
          'SET',
          args.map(arg => Buffer.from(arg)),
        )
        return encodeRedisValue(result.value, { version: 2 }).toString()
      }
      assert.strictEqual(await run('k', 'a'), '+OK\r\n')
      assert.strictEqual(await run('k', 'b', 'IFEQ', 'a'), reply)
    })
  }
})

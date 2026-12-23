import { describe, test } from 'node:test'
import assert from 'node:assert'
import {
  ClientSession,
  RedisResult,
  RedisServerState,
  RedisValue,
  createRedisCommandExecutor,
} from '../src/internal'

// The replies per profile are in
// tests-integration/compatibility/script-show.test.ts. SCRIPT FLUSH is here
// because it would empty the cache of a shared real server.
describe('SCRIPT SHOW', () => {
  test('misses after SCRIPT FLUSH and keeps the bytes of the script', async () => {
    const server = new RedisServerState({ compatibility: 'valkey-8.0' })
    const executor = createRedisCommandExecutor({
      compatibility: server.profile,
    })
    const session = new ClientSession({ server, executor })
    const script = Buffer.concat([
      Buffer.from("return '"),
      Buffer.from([0xff, 0xc3, 0x28]),
      Buffer.from("'"),
    ])
    const sha = Buffer.from(server.scriptCache.load(script))
    const show = () => session.execute('script', [Buffer.from('show'), sha])

    assert.deepStrictEqual(
      await show(),
      RedisResult.create(RedisValue.bulkString(script)),
    )

    await session.execute('script', [Buffer.from('flush')])
    assert.deepStrictEqual(
      await show(),
      RedisResult.error('No matching script.', 'NOSCRIPT'),
    )
  })
})

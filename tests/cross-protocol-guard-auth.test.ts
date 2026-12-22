import { describe, test } from 'node:test'
import assert from 'node:assert'
import { connect } from 'node:net'
import {
  RedisServerState,
  Resp2Server,
  createRedisCommandExecutor,
} from '../src/internal'
import type { CompatibilitySpec } from '../src/core/compatibility'

/**
 * `POST` from an unauthenticated client of a `requirepass` server (#718).
 * Probed on redis 6.2.14, 8.0.0 and valkey 9.0.0 with `--requirepass`: 6.2
 * finds the command and asks for AUTH first, later versions drop the client
 * at the failed lookup.
 */
describe('cross-protocol guard before AUTH', () => {
  /** What the server sends for `POST x`, up to its first reply or its close. */
  async function post(compatibility: CompatibilitySpec): Promise<string> {
    const server = new Resp2Server({
      server: new RedisServerState({ compatibility, requirepass: 'pw' }),
      executor: createRedisCommandExecutor({ compatibility }),
    })
    await server.listen()
    const socket = connect(server.getPort(), '127.0.0.1')
    try {
      return await new Promise<string>((resolve, reject) => {
        socket.on('data', chunk => resolve(chunk.toString()))
        socket.on('end', () => resolve('(closed)'))
        socket.on('error', reject)
        socket.write('POST x\r\n')
      })
    } finally {
      socket.destroy()
      await server.close()
    }
  }

  test('6.2 answers NOAUTH', async () => {
    assert.strictEqual(
      await post('redis-6.2'),
      '-NOAUTH Authentication required.\r\n',
    )
  })

  for (const preset of ['redis-7.0', 'redis-8.0', 'valkey-9.0'] as const) {
    test(`${preset} drops the connection`, async () => {
      assert.strictEqual(await post(preset), '(closed)')
    })
  }
})

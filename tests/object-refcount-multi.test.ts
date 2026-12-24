import { test } from 'node:test'
import assert from 'node:assert'

import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  type RedisValue,
} from '../src/internal'

// What `compatibility/object-refcount-multi.test.ts` cannot ask of a shared
// server: probed on redis-server 6.2.14, 8.0.0 and valkey-server 9.0.0 (#875).

function start() {
  const server = new RedisServerState({ enableDebugCommand: 'yes' })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  const session = new ClientSession({ server, executor })
  return async (line: string): Promise<RedisValue> => {
    const [command, ...args] = line.split(' ')
    const buffers = args.map(arg => Buffer.from(arg))
    return (await session.execute(command, buffers)).value
  }
}

test('no integer is shared under an LRU policy, so the queue holds it', async () => {
  const run = start()
  await run('CONFIG SET maxmemory 100mb')
  await run('CONFIG SET maxmemory-policy allkeys-lru')
  await run('MULTI')
  await run('SET k 5')
  await run('OBJECT REFCOUNT k')
  const reply = await run('EXEC')
  assert.ok(reply.kind === 'array' && reply.items)
  assert.deepStrictEqual(reply.items[1], { kind: 'integer', value: 2 })
})

test('DEBUG OBJECT shows the same count', async () => {
  const run = start()
  await run('MULTI')
  await run('SET k v')
  await run('DEBUG OBJECT k')
  const reply = await run('EXEC')
  assert.ok(reply.kind === 'array' && reply.items)
  assert.match(JSON.stringify(reply.items[1]), / refcount:2 /)
  assert.match(JSON.stringify(await run('DEBUG OBJECT k')), / refcount:1 /)
})

import assert from 'node:assert'
import { describe, test } from 'node:test'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  encodeRedisValue,
  type CompatibilitySpec,
} from '../src/internal'

function connect(compatibility: CompatibilitySpec): ClientSession {
  const server = new RedisServerState({ compatibility })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  return new ClientSession({ server, executor })
}

async function run(session: ClientSession, ...args: string[]) {
  const [name, ...rest] = args.map(arg => Buffer.from(arg))
  const result = await session.execute(name.toString(), rest)
  return encodeRedisValue(result.value).toString()
}

// #714. The integration profiles stop at Valkey 8.0 and 9.0: probed on
// valkey-server 8.1.0.
test('Valkey 8.1 parses the CLIENT KILL filters in CLIENT LIST', async () => {
  const session = connect({ flavor: 'valkey', version: '8.1.0' })
  const syntax = '-ERR syntax error\r\n'
  const empty = '$0\r\n\r\n'
  assert.strictEqual(await run(session, 'CLIENT', 'LIST', 'ID', 'abc'), syntax)
  assert.strictEqual(await run(session, 'CLIENT', 'LIST', 'ID'), syntax)
  assert.strictEqual(
    await run(session, 'CLIENT', 'LIST', 'TYPE', 'master', 'SKIPME', 'yes'),
    empty,
  )
  assert.strictEqual(
    await run(session, 'CLIENT', 'KILL', 'ID', '9999991', '9999992'),
    ':0\r\n',
  )
  assert.strictEqual(await run(session, 'CLIENT', 'KILL', 'ID', 'abc'), syntax)
})

describe('INFO and CONFIG without a listener', () => {
  test('maxmemory follows CONFIG SET', async () => {
    const session = connect('redis-7.0')
    await run(session, 'CONFIG', 'SET', 'maxmemory', '1536kb')
    await run(session, 'CONFIG', 'SET', 'maxmemory-policy', 'allkeys-lru')
    const info = await run(session, 'INFO', 'memory')
    assert.match(info, /^maxmemory:1572864\r$/m)
    assert.match(info, /^maxmemory_human:1.50M\r$/m)
    assert.match(info, /^maxmemory_policy:allkeys-lru\r$/m)
  })

  test('port and bind are the defaults, and cannot be moved', async () => {
    const session = connect('redis-7.0')
    assert.match(await run(session, 'INFO', 'server'), /^tcp_port:6379\r$/m)
    assert.strictEqual(
      await run(session, 'CONFIG', 'GET', 'bind'),
      '*2\r\n$4\r\nbind\r\n$6\r\n* -::*\r\n',
    )
    assert.strictEqual(
      await run(session, 'CONFIG', 'SET', 'port', '7000'),
      "-ERR CONFIG SET failed (possibly related to argument 'port') - Unable to listen on this port. Check server logs.\r\n",
    )
    // The listener moves last: a bad value elsewhere is the error.
    assert.match(
      await run(session, 'CONFIG', 'SET', 'port', '7000', 'timeout', 'abc'),
      /'timeout'/,
    )
  })
})

import assert from 'node:assert'
import { describe, test } from 'node:test'
import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  encodeRedisValue,
  type CompatibilitySpec,
} from '../src/internal'

function connect(
  compatibility: CompatibilitySpec,
  clientAddress?: string,
): ClientSession {
  const server = new RedisServerState({ compatibility })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  return new ClientSession({ server, executor, clientAddress })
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

// #647. New in 9.0: valkey 8.1 has none of these filters.
test('Valkey 8.1 refuses the CLIENT LIST filters of 9.0', async () => {
  const session = connect({ flavor: 'valkey', version: '8.1.0' })
  for (const option of ['NAME', 'IDLE', 'DB', 'NOT-ID', 'NOT-TYPE']) {
    for (const subcommand of ['LIST', 'KILL']) {
      assert.strictEqual(
        await run(session, 'CLIENT', subcommand, option, '5'),
        '-ERR syntax error\r\n',
      )
    }
  }
})

// #647, valkey@9.0.0:src/networking.c:4801 (clientMatchesIpFilter).
test('CLIENT LIST IP takes an IPv6 address without its brackets', async () => {
  const session = connect('valkey-9.0', '[::1]:5000')
  const empty = '$0\r\n\r\n'
  assert.match(await run(session, 'CLIENT', 'LIST', 'IP', '::1'), /id=/)
  assert.strictEqual(await run(session, 'CLIENT', 'LIST', 'IP', '::'), empty)
  assert.strictEqual(
    await run(session, 'CLIENT', 'LIST', 'NOT-IP', '::1'),
    empty,
  )
})

test('CLIENT LIST DB is bounded by the number of databases', async () => {
  const session = connect('valkey-9.0')
  assert.strictEqual(
    await run(session, 'CLIENT', 'LIST', 'DB', '1'),
    '-ERR DB number should be between 0 and 0\r\n',
  )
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

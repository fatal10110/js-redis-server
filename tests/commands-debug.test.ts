import { describe, test } from 'node:test'
import assert from 'node:assert'

import {
  ClientSession,
  RedisServerState,
  createRedisCommandExecutor,
  type CompatibilitySpec,
} from '../src/internal'
import { createRedisMock, createRedisServer } from '../src'

type EnableDebugCommand = 'no' | 'local' | 'yes'

function start(
  options: {
    enableDebugCommand?: EnableDebugCommand
    compatibility?: CompatibilitySpec
    requirepass?: string
    databaseCount?: number
    clientAddress?: string
  } = {},
) {
  const { clientAddress, ...stateOptions } = options
  const server = new RedisServerState({
    enableDebugCommand: 'yes',
    ...stateOptions,
  })
  const executor = createRedisCommandExecutor({ compatibility: server.profile })
  const connect = () => {
    const session = new ClientSession({ server, executor, clientAddress })
    return async (command: string, ...args: string[]) => {
      const { value } = await session.execute(
        command,
        args.map(arg => Buffer.from(arg)),
      )
      if (value.kind === 'error') return `${value.code} ${value.message}`
      if (value.kind === 'bulk-string') return value.value?.toString() ?? null
      return 'value' in value ? value.value : null
    }
  }
  return { server, connect, run: connect() }
}

const REFUSED = /^ERR DEBUG command not allowed\. /
const LIBRARY = (name: string) =>
  `#!lua name=${name}\nredis.register_function('f_${name}', function() return 1 end)`

describe('enable-debug-command', () => {
  test('is off by default, but not on Redis 6.2', async () => {
    const off = { enableDebugCommand: undefined }
    assert.match(String(await start(off).run('debug', 'sleep', '0')), REFUSED)
    const legacy = start({ ...off, compatibility: 'redis-6.2' })
    assert.strictEqual(await legacy.run('debug', 'sleep', '0'), 'OK')
  })

  test('local allows loopback clients only', async () => {
    for (const [clientAddress, allowed] of [
      ['127.0.0.1:5000', true],
      ['[::1]:5000', true],
      // No address: a client in this process.
      [undefined, true],
      ['127.0.0.2:5000', false],
      ['172.17.0.1:5000', false],
    ] as const) {
      const { run } = start({ enableDebugCommand: 'local', clientAddress })
      const reply = String(await run('debug', 'sleep', '0'))
      assert.strictEqual(reply === 'OK', allowed, clientAddress)
      if (!allowed) assert.match(reply, REFUSED)
    }
  })

  test('is checked before the password, except on Valkey 9.0', async () => {
    const refusal = (compatibility: CompatibilitySpec) =>
      start({
        enableDebugCommand: 'no',
        requirepass: 'pw',
        compatibility,
      }).run('debug', 'sleep', '0')
    assert.match(String(await refusal('redis-7.0')), REFUSED)
    assert.match(String(await refusal('valkey-8.0')), REFUSED)
    assert.strictEqual(
      await refusal('valkey-9.0'),
      'NOAUTH Authentication required.',
    )
  })

  test('is an option of the servers and mocks, on every node', async () => {
    const server = await createRedisServer({ enableDebugCommand: 'yes' })
    const cluster = await createRedisServer({
      cluster: { masters: 1, replicas: 1 },
      enableDebugCommand: 'local',
    })
    const mock = await createRedisMock({ enableDebugCommand: 'yes' })
    try {
      assert.strictEqual(server.state.enableDebugCommand, 'yes')
      assert.deepStrictEqual(
        cluster.nodes.map(node => node.server.enableDebugCommand),
        ['local', 'local'],
      )
      assert.strictEqual(mock.state?.enableDebugCommand, 'yes')
    } finally {
      await Promise.all([server.close(), cluster.close(), mock.close()])
    }
  })
})

describe('DEBUG SLEEP', () => {
  test('stalls the clients of its server until it is closed', async () => {
    const { server, connect, run } = start()
    const other = connect()
    const sleeping = run('debug', 'sleep', '1000000')
    let answered = false
    const ping = other('ping').then(reply => {
      answered = true
      return reply
    })
    await new Promise(resolve => setTimeout(resolve, 30))
    assert.strictEqual(answered, false)

    server.close()
    assert.strictEqual(await sleeping, 'OK')
    assert.strictEqual(await ping, 'PONG')
  })
})

describe('DEBUG RELOAD', () => {
  test('drops an empty hash of HSETEX', async () => {
    const { run } = start({ compatibility: 'valkey-9.0' })
    await run('hsetex', 'h', 'EX', '0', 'FIELDS', '1', 'f', '1')
    assert.strictEqual(await run('type', 'h'), 'hash')
    assert.strictEqual(await run('debug', 'reload'), 'OK')
    assert.strictEqual(await run('exists', 'h'), 0)
  })

  test('without a saved file fails once the data is gone', async () => {
    for (const [compatibility, message] of [
      ['redis-7.0', 'ERR Error trying to load the RDB dump'],
      [
        'redis-7.2',
        'ERR Error trying to load the RDB dump, check server logs.',
      ],
    ] as const) {
      const { run } = start({ compatibility })
      await run('set', 'key', 'v')
      assert.strictEqual(await run('debug', 'reload', 'nosave'), message)
      assert.strictEqual(await run('get', 'key'), null)
    }
  })

  test('NOFLUSH without MERGE cannot load a key that exists', async () => {
    const { run } = start()
    await run('set', 'key', 'v')
    assert.strictEqual(
      await run('debug', 'reload', 'noflush'),
      'ERR Error trying to load the RDB dump, check server logs.',
    )
    assert.strictEqual(await run('get', 'key'), 'v')

    await run('del', 'key')
    assert.strictEqual(await run('debug', 'reload', 'nosave', 'noflush'), 'OK')
    assert.strictEqual(await run('get', 'key'), 'v')
  })

  test('the mock forgets the saved file on reset', async () => {
    const mock = await createRedisMock({ enableDebugCommand: 'yes' })
    try {
      const server = mock.state!
      const executor = createRedisCommandExecutor()
      const session = new ClientSession({ server, executor })
      await session.execute('debug', [Buffer.from('reload')])
      assert.ok(server.persistence.rdbFile)
      await mock.reset()
      assert.strictEqual(server.persistence.rdbFile, undefined)
    } finally {
      await mock.close()
    }
  })

  test('covers every database', async () => {
    const { run } = start({ databaseCount: 2 })
    await run('set', 'key', 'zero')
    await run('select', '1')
    await run('set', 'key', 'one')
    assert.strictEqual(await run('debug', 'reload'), 'OK')
    assert.strictEqual(await run('get', 'key'), 'one')
    await run('select', '0')
    assert.strictEqual(await run('get', 'key'), 'zero')
  })

  test('drops an expired key without an event', async () => {
    const { server, run } = start({ databaseCount: 1 })
    const events: string[] = []
    await run('set', 'key', 'v', 'px', '5')
    server.getDatabase(0).subscribe(event => events.push(event.type))
    const until = Date.now() + 10
    while (Date.now() < until);
    assert.strictEqual(await run('debug', 'reload'), 'OK')
    assert.strictEqual(await run('exists', 'key'), 0)
    assert.deepStrictEqual(events, ['flush'])
  })

  test('keeps scripts, and brings back the saved functions', async () => {
    const { server, run } = start()
    const sha = String(await run('script', 'load', 'return 7'))
    await run('function', 'load', LIBRARY('saved'))
    assert.strictEqual(await run('debug', 'reload'), 'OK')
    assert.strictEqual(await run('evalsha', sha, '0'), 7)

    await run('function', 'delete', 'saved')
    await run('function', 'load', LIBRARY('later'))
    assert.strictEqual(await run('debug', 'reload', 'nosave'), 'OK')
    assert.deepStrictEqual(
      server.functionRegistry.list().map(library => library.name),
      ['saved'],
    )
  })

  test('keeps the access data the eviction policy needs, only', async () => {
    const { server, run } = start()
    for (const [policy, idle] of [
      ['noeviction', 0],
      ['allkeys-lru', 100],
    ] as const) {
      await run('config', 'set', 'maxmemory-policy', policy)
      server
        .getDatabase(0)
        .set(
          Buffer.from('key'),
          { type: 'string', value: Buffer.from('v') },
          { access: { at: Date.now() - 100_000 } },
        )
      await run('debug', 'reload')
      const seconds = Number(await run('object', 'idletime', 'key'))
      assert.ok(seconds === idle || seconds === idle + 1, `${seconds}`)
    }

    await run('config', 'set', 'maxmemory-policy', 'allkeys-lfu')
    server
      .getDatabase(0)
      .set(
        Buffer.from('key'),
        { type: 'string', value: Buffer.from('v') },
        { access: { at: Date.now(), frequency: 77 } },
      )
    await run('debug', 'reload')
    assert.ok(Number(await run('object', 'freq', 'key')) >= 76)
  })

  test('is not replicated', async () => {
    const cluster = await createRedisServer({
      cluster: { masters: 1, replicas: 1 },
      enableDebugCommand: 'yes',
    })
    try {
      const [master, replica] = cluster.nodes.map(node => node.server)
      const key = Buffer.from('key')
      const executor = createRedisCommandExecutor()
      const session = new ClientSession({ server: master, executor })
      await session.execute('debug', [Buffer.from('reload')])
      await session.execute('set', [key, Buffer.from('v')])
      const deadline = Date.now() + 2000
      while (!replica.getDatabase(0).peekExists(key)) {
        assert.ok(Date.now() < deadline, 'SET was not replicated')
        await new Promise(resolve => setTimeout(resolve, 5))
      }
      await session.execute('debug', [
        Buffer.from('reload'),
        Buffer.from('nosave'),
      ])
      await new Promise(resolve => setTimeout(resolve, 20))
      assert.strictEqual(master.getDatabase(0).peekExists(key), false)
      assert.strictEqual(replica.getDatabase(0).peekExists(key), true)
    } finally {
      await cluster.close()
    }
  })
})

describe('DEBUG OBJECT', () => {
  test('is no access, and shows a key that has expired', async () => {
    const { server, run } = start()
    const key = Buffer.from('key')
    const db = server.getDatabase(0)
    db.set(
      key,
      { type: 'string', value: Buffer.from('v') },
      { access: { at: Date.now() - 100_000 }, expiresAt: Date.now() - 1 },
    )
    for (let i = 0; i < 2; i++) {
      assert.match(
        String(await run('debug', 'object', 'key')),
        /^Value at:0x[0-9a-f]+ refcount:1 encoding:embstr serializedlength:2 lru:\d+ lru_seconds_idle:10[01]$/,
      )
    }
  })

  test('reads the access field both ways on Valkey', async () => {
    const { run } = start({ compatibility: 'valkey-9.0' })
    await run('config', 'set', 'maxmemory-policy', 'allkeys-lfu')
    await run('set', 'key', 'v')
    const minutes = Math.floor(Date.now() / 60_000) & 0xffff
    const reply = String(await run('debug', 'object', 'key'))
    const [, lru, frequency, minute] =
      / lru:(\d+) lru_seconds_idle:\d+ lfu_freq:(\d+) lfu_access_time_minutes:(\d+)$/.exec(
        reply,
      )!
    assert.strictEqual(frequency, '5')
    assert.ok([minutes, minutes + 1].includes(Number(minute)))
    assert.strictEqual(Number(lru), Number(minute) * 256 + 5)
  })
})

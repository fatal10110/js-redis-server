import { afterEach, beforeEach, describe, mock, test } from 'node:test'
import assert from 'node:assert'
import { createInMemoryClient, type InMemoryRedisClient } from '../src'

// #784: only Redis 6.2 scripts have `print`. The engine's module writes it
// with the `console.log` it bound while loading, and under `node --test` a test
// file's stdout carries the runner's events, so the text broke them. It goes
// to stderr instead.
describe('Lua print (redis 6.2)', () => {
  const clients: InMemoryRedisClient[] = []
  let logged: unknown[][]
  let errors: unknown[][]

  beforeEach(() => {
    logged = []
    errors = []
    mock.method(console, 'log', (...args: unknown[]) => logged.push(args))
    mock.method(console, 'error', (...args: unknown[]) => errors.push(args))
  })

  afterEach(() => {
    mock.restoreAll()
    for (const client of clients.splice(0)) {
      client.close()
    }
  })

  async function connect(): Promise<InMemoryRedisClient> {
    const client = await createInMemoryClient({ compatibility: 'redis-6.2' })
    clients.push(client)
    return client
  }

  test('print writes to stderr, whatever way a script reaches it', async () => {
    const client = await connect()
    for (const script of [
      "print('a', 1, nil, true)",
      "_G.print('a', 1, nil, true)",
      'loadstring("print(\'a\', 1, nil, true)")()',
    ]) {
      errors.length = 0
      assert.strictEqual(await client.command('EVAL', script, '0'), null)
      assert.deepStrictEqual(errors, [['a\t1\tnil\ttrue']], script)
    }
    assert.deepStrictEqual(logged, [])
  })

  test('engines that load at the same time all write to stderr', async () => {
    const connected = await Promise.all([connect(), connect(), connect()])
    await Promise.all(
      connected.map((client, i) => client.command('EVAL', `print(${i})`, '0')),
    )
    assert.deepStrictEqual(errors.flat().sort(), ['0', '1', '2'])
    assert.deepStrictEqual(logged, [])
  })

  test('console.log is left as it was', async () => {
    const { log } = console
    const client = await connect()
    const loading = client.command('EVAL', 'return 1', '0')
    console.log('while loading')
    await loading
    console.log.bind(console)('after')
    assert.strictEqual(console.log, log)
    assert.strictEqual(Object.hasOwn(console.log, 'bind'), false)
    assert.deepStrictEqual(logged, [['while loading'], ['after']])
    assert.deepStrictEqual(errors, [])
  })
})

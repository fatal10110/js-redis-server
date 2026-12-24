import { describe, test, type TestContext } from 'node:test'
import assert from 'node:assert'
import { Redis, type RedisOptions } from 'ioredis'
import { createRedisMock, type RedisMock } from '../../src/mock'

// What an application does about failing and slow commands, tested with
// `mock.failNext()` and `mock.delay()` (#723).

async function start(
  t: TestContext,
  options: RedisOptions = {},
): Promise<{ mock: RedisMock; client: Redis }> {
  const mock = await createRedisMock()
  t.after(() => mock.close())
  const client = new Redis(mock.url, { lazyConnect: true, ...options })
  client.on('error', () => {})
  t.after(() => client.disconnect())
  await client.connect()
  return { mock, client }
}

describe('ioredis against injected faults', { timeout: 20_000 }, () => {
  // The example of docs/API.md.
  test('an application retries while the server is loading', async t => {
    const { mock, client } = await start(t)
    async function getWithRetry(key: string, attempts = 3) {
      for (;;) {
        try {
          return await client.get(key)
        } catch (err) {
          const loading = (err as Error).message.startsWith('LOADING')
          if (!loading || --attempts === 0) throw err
        }
      }
    }

    await mock.seed([{ key: 'greeting', type: 'string', value: 'hello' }])
    const loading = 'LOADING Redis is loading the dataset in memory'
    mock.failNext('GET', loading)
    mock.failNext('GET', loading)
    assert.strictEqual(await getWithRetry('greeting'), 'hello')

    for (let i = 0; i < 3; i++) mock.failNext('GET', loading)
    await assert.rejects(getWithRetry('greeting'), { message: loading })
  })

  test('reconnectOnError sends a refused write again', async t => {
    const { mock, client } = await start(t, {
      reconnectOnError: err => (err.message.startsWith('READONLY') ? 2 : false),
    })
    mock.failNext(
      'SET',
      "READONLY You can't write against a read only replica.",
    )
    assert.strictEqual(await client.set('key', 'v'), 'OK')
    assert.strictEqual(await client.get('key'), 'v')
  })

  test('a transaction with a failed command is aborted', async t => {
    const { mock, client } = await start(t)
    mock.failNext('SET', 'BUSY Redis is busy running a script.')
    await assert.rejects(client.multi().set('key', 'v').exec(), /^.*EXECABORT/)
    assert.strictEqual(await client.exists('key'), 0)
  })

  test('commandTimeout gives up on a delayed reply', async t => {
    const { mock, client } = await start(t, { commandTimeout: 100 })
    mock.delay('INCR', 60_000)
    await assert.rejects(client.incr('n'), /Command timed out/)
    mock.delay('INCR', 0)
    // The command had run: only its reply was late.
    assert.strictEqual(await client.incr('n'), 2)
  })
})

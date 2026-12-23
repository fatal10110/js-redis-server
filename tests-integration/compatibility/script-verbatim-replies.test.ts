import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame } from '../utils'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * A verbatim reply (INFO, LOLWUT, MEMORY DOCTOR) a script reads after
 * `redis.setresp(3)` (#838). From 7.0 it is a `{verbatim_string=}` table.
 * 6.2 has no conversion for it and pushes nothing
 * (redis@6.2.14:src/scripting.c:235-246), so Lua takes what is left on the
 * stack as the result: the called function, `redis.call` or `redis.pcall`,
 * which a script returns as a null.
 */
const testRunner = new TestRunner()
const legacy = activeProfile === 'redis-6.2'

/** A call whose reply is short and the same on every run. */
const INFO = "'info','cluster'"
const infoText = '# Cluster\r\ncluster_enabled:0\r\n'
const bulk = `$${infoText.length}\r\n${infoText}\r\n`
const verbatim = `=${infoText.length + 4}\r\ntxt:${infoText}\r\n`

describe(`verbatim replies in scripts (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let resp2: RawRedisConnection
  let resp3: RawRedisConnection

  async function send(
    conn: RawRedisConnection,
    ...args: string[]
  ): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString('binary')
  }

  const evalOn = (conn: RawRedisConnection, script: string) =>
    send(conn, 'EVAL', `redis.setresp(3); ${script}`, '0')

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    resp2 = await RawRedisConnection.connect('127.0.0.1', port)
    resp3 = await RawRedisConnection.connect('127.0.0.1', port)
    await send(resp3, 'HELLO', '3')
  })

  after(async () => {
    resp2?.close()
    resp3?.close()
    await testRunner.cleanup()
  })

  test('returned as is: a null on 6.2, the text from 7.0', async () => {
    for (const call of ['call', 'pcall']) {
      const script = `return redis.${call}(${INFO})`
      assert.strictEqual(await evalOn(resp2, script), legacy ? '$-1\r\n' : bulk)
      assert.strictEqual(
        await evalOn(resp3, script),
        legacy ? '_\r\n' : verbatim,
      )
    }
  })

  test('inside a returned array it keeps its place', async () => {
    const script = `return {1, redis.call(${INFO}), 2}`
    assert.strictEqual(
      await evalOn(resp2, script),
      `*3\r\n:1\r\n${legacy ? '$-1\r\n' : bulk}:2\r\n`,
    )
    assert.strictEqual(
      await evalOn(resp3, script),
      `*3\r\n:1\r\n${legacy ? '_\r\n' : verbatim}:2\r\n`,
    )
  })

  test(
    'every verbatim reply is a null on 6.2',
    { skip: !legacy && '6.2 only' },
    async () => {
      for (const command of [
        "'info'",
        "'lolwut','version','8'",
        "'memory','doctor'",
      ]) {
        const script = `return redis.call(${command})`
        assert.strictEqual(await evalOn(resp2, script), '$-1\r\n', command)
        assert.strictEqual(await evalOn(resp3, script), '_\r\n', command)
      }
    },
  )

  test('it is true in a condition', async () => {
    assert.strictEqual(
      await evalOn(resp2, `if redis.call(${INFO}) then return 1 end return 0`),
      ':1\r\n',
    )
  })

  test('a table a script builds itself is not taken for one', async () => {
    assert.strictEqual(
      await evalOn(
        resp2,
        "return {verbatim_string={format='txt', string='hi'}}",
      ),
      legacy ? '*0\r\n' : '$2\r\nhi\r\n',
    )
  })

  test('without setresp(3), or back at 2, it is a string', async () => {
    const type = `return type(redis.call(${INFO}))`
    assert.strictEqual(await send(resp3, 'EVAL', type, '0'), '$6\r\nstring\r\n')
    assert.strictEqual(
      await evalOn(resp2, `redis.setresp(2); ${type}`),
      '$6\r\nstring\r\n',
    )
  })

  // KNOWN GAP: a host callback cannot hand the script a function
  // (lua-redis-wasm 2.1.0, #540), so on 6.2 the script still sees a table.
  test(
    'the script sees the function it called on 6.2',
    {
      skip: !legacy && '6.2 only',
      todo:
        testRunner.backend !== 'real' &&
        'lua-redis-wasm cannot return a function (#540)',
    },
    async () => {
      assert.strictEqual(
        await evalOn(resp2, `return type(redis.pcall(${INFO}))`),
        '$8\r\nfunction\r\n',
      )
      assert.strictEqual(
        await evalOn(resp2, `return redis.call(${INFO}) == redis.call`),
        ':1\r\n',
      )
    },
  )
})

import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { legacy } from '../profile-wording'
import { RawRedisConnection } from '../raw-tcp/raw-connection'

/**
 * On 6.2 every script starts with the same `math.random` numbers, until
 * `redis.replicate_commands()` picks a new seed; from 7.0 the call does nothing
 * (#945). Probed on redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0.
 */
const testRunner = new TestRunner()

const DRAW = 'math.random(1000000)'

describe(`math.random after redis.replicate_commands (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let connection: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    connection = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    connection?.close()
    await testRunner.cleanup()
  })

  async function send(...args: string[]): Promise<string> {
    connection.write(commandFrame(...args))
    return (await connection.readRawFrame()).toString()
  }

  /** The integers a script returns. */
  async function numbers(script: string, ...keys: string[]): Promise<number[]> {
    const reply = await send('EVAL', script, String(keys.length), ...keys)
    assert.match(reply, /^\*\d+\r\n(:\d+\r\n)+$/, script)
    return [...reply.matchAll(/:(\d+)/g)].map(match => Number(match[1]))
  }

  if (!legacy) {
    test('does not change the numbers', async () => {
      const script = (call: string) =>
        `math.randomseed(5) local a = ${DRAW} ${call} return {a, ${DRAW}, ${DRAW}}`
      assert.deepStrictEqual(
        await numbers(script('redis.replicate_commands()')),
        await numbers(script('')),
      )
    })
    return
  }

  const FIRST = [170829, 749902]
  const PLAIN = `return {${DRAW}, ${DRAW}}`

  for (const [name, before] of Object.entries({
    'at the start': 'redis.replicate_commands()',
    'through another name': 'local r = redis r["replicate_commands"]()',
    'through pcall': 'pcall(redis.replicate_commands)',
    'after a read': "redis.call('get', KEYS[1]) redis.replicate_commands()",
    'after a write that was refused':
      "redis.pcall('incr', KEYS[1], 'x') redis.replicate_commands()",
    'after math.randomseed': 'math.randomseed(5) redis.replicate_commands()',
  })) {
    test(`gives other numbers on each run: ${name}`, async () => {
      const key = randomKey()
      const runs = [
        await numbers(`${before} ${PLAIN}`, key),
        await numbers(`${before} ${PLAIN}`, key),
        FIRST,
      ]
      assert.strictEqual(new Set(runs.map(String)).size, 3, String(runs))
      // The next script starts as ever.
      assert.deepStrictEqual(await numbers(PLAIN), FIRST)
    })
  }

  test('changes only the numbers that follow, on every call', async () => {
    const call = 'redis.replicate_commands()'
    const script = `local a = ${DRAW} ${call} local b = ${DRAW} ${call} return {a, b, ${DRAW}}`
    const [one, two] = [await numbers(script), await numbers(script)]
    assert.strictEqual(one[0], FIRST[0])
    assert.strictEqual(two[0], FIRST[0])
    assert.notDeepStrictEqual(one, two)
  })

  test('does nothing once the script has written', async () => {
    for (const write of ["'set', KEYS[1], 'v'", "'del', KEYS[1]"]) {
      assert.deepStrictEqual(
        await numbers(
          `redis.call(${write}) redis.replicate_commands() ${PLAIN}`,
          randomKey(),
        ),
        FIRST,
      )
    }
  })

  test('leaves math.randomseed to the script', async () => {
    assert.deepStrictEqual(
      await numbers(
        `redis.replicate_commands() math.randomseed(5) return {${DRAW}}`,
      ),
      [524840],
    )
  })
})

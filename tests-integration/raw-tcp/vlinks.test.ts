import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * VLINKS (#350), captured from redis-server 8.0.0, the only profile that has it.
 * A real server draws the number of levels of an element at random and orders
 * the links of a level as it made them, so these tests compare the last level
 * only, and only of sets where an element has one possible link there. What the
 * mock approximates is in tests/vlinks.test.ts.
 */
const testRunner = new TestRunner()

const WRONG_TYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const ARITY = "-ERR wrong number of arguments for 'VLINKS' command\r\n"

const bulk = (text: string) => `$${text.length}\r\n${text}\r\n`
const bulks = (...texts: string[]) =>
  `*${texts.length}\r\n${texts.map(bulk).join('')}`

/** An array of one level or more, the last of them `level`. */
function assertLastLevel(actual: string, level: string): void {
  assert.match(actual, /^\*[1-9]\d*\r\n[*%]/)
  assert.ok(
    actual.endsWith(level),
    `${JSON.stringify(actual)} does not end with ${JSON.stringify(level)}`,
  )
}

describe(
  `VLINKS (${testRunner.getBackendName()}, ${activeProfile})`,
  { skip: activeProfile !== 'redis-8.0' && 'Redis 8.0 only' },
  () => {
    let conn: RawRedisConnection
    let resp3: RawRedisConnection

    before(async () => {
      const port = await testRunner.setupRawStandalone()
      conn = await RawRedisConnection.connect('127.0.0.1', port)
      resp3 = await RawRedisConnection.connect('127.0.0.1', port)
      await reply3('HELLO', '3')
    })

    after(async () => {
      conn?.close()
      resp3?.close()
      await testRunner.cleanup()
    })

    async function exchange(
      on: RawRedisConnection,
      args: string[],
    ): Promise<string> {
      on.write(commandFrame(...args))
      return (await on.readRawFrame()).toString('latin1')
    }
    const reply = (...args: string[]) => exchange(conn, args)
    const reply3 = (...args: string[]) => exchange(resp3, args)

    /** A new set of two-dimensional `elements`, each VADDed with `options`. */
    async function setOf(
      elements: Record<string, string>,
      ...options: string[]
    ): Promise<string> {
      const key = `vlinks:${randomKey()}`
      for (const [element, vector] of Object.entries(elements)) {
        const add = [key, 'VALUES', '2', ...vector.split(' '), element]
        assert.strictEqual(await reply('VADD', ...add, ...options), ':1\r\n')
      }
      return key
    }

    test('replies the neighbors of an element, level by level', async () => {
      const key = await setOf({ a: '1 0', b: '0 1' })
      assertLastLevel(await reply('VLINKS', key, 'a'), bulks('b'))
      assertLastLevel(await reply('vlinks', key, 'b'), bulks('a'))
      assertLastLevel(await reply3('VLINKS', key, 'a'), bulks('b'))
    })

    test('WITHSCORES adds the scores, a map on RESP3', async () => {
      const key = await setOf({ a: '1 0', c: '1 1' })
      const score = '0.8535534143447876'
      assertLastLevel(
        await reply('VLINKS', key, 'a', 'WITHSCORES'),
        bulks('c', score),
      )
      assertLastLevel(
        await reply3('VLINKS', key, 'a', 'withScores'),
        `%1\r\n${bulk('c')},${score}\r\n`,
      )
    })

    // VSIM ... ELE replies other scores: it quantizes the element once more.
    for (const [quantization, near, opposite] of [
      ['Q8', '0.7976378202438354', '7.843375205993652e-4'],
      ['NOQUANT', '0.7999999523162842', '0'],
      ['BIN', '1', '0'],
    ]) {
      test(`the scores compare the stored ${quantization} vectors`, async () => {
        for (const [vector, score] of [
          ['1 3', near],
          ['-3 -1', opposite],
        ]) {
          const key = await setOf({ a: '3 1', b: vector }, quantization)
          assertLastLevel(
            await reply('VLINKS', key, 'a', 'WITHSCORES'),
            bulks('b', score),
          )
        }
      })
    }

    test('an element alone has no neighbors', async () => {
      const key = await setOf({ a: '1 0' })
      assertLastLevel(await reply('VLINKS', key, 'a'), '*0\r\n')
      assertLastLevel(await reply('VLINKS', key, 'a', 'WITHSCORES'), '*0\r\n')
      assertLastLevel(await reply3('VLINKS', key, 'a', 'WITHSCORES'), '%0\r\n')
    })

    test('replies null for an unknown element or key', async () => {
      const key = await setOf({ a: '1 0' })
      const missing = `vlinks:${randomKey()}`
      for (const args of [
        [key, 'x'],
        [key, 'x', 'WITHSCORES'],
        [missing, 'a'],
        [missing, 'a', 'WITHSCORES'],
      ]) {
        assert.strictEqual(await reply('VLINKS', ...args), '$-1\r\n')
        assert.strictEqual(await reply3('VLINKS', ...args), '_\r\n')
      }
    })

    test('checks its arguments before the key and its type', async () => {
      const text = `vlinks:${randomKey()}`
      const missing = `vlinks:${randomKey()}`
      await reply('SET', text, 'v')
      for (const args of [
        [],
        [text],
        [text, 'a', 'BADOPT'],
        [missing, 'a', 'BADOPT'],
        [text, 'a', 'WITHSCORES', 'WITHSCORES'],
      ]) {
        assert.strictEqual(await reply('vlinks', ...args), ARITY)
      }
      assert.strictEqual(await reply('VLINKS', text, 'a'), WRONG_TYPE)
    })

    test('in MULTI and from a script', async () => {
      const key = await setOf({ a: '1 0', b: '0 1' })
      await reply('MULTI')
      assert.strictEqual(await reply('VLINKS', key, 'a'), '+QUEUED\r\n')
      assert.strictEqual(await reply('VLINKS', key), '+QUEUED\r\n')
      const exec = await reply('EXEC')
      assert.ok(exec.startsWith('*2\r\n'), exec)
      assert.ok(exec.endsWith(bulks('b') + ARITY), exec)

      const script = "return redis.pcall('VLINKS', KEYS[1], 'a', 'WITHSCORES')"
      assertLastLevel(await reply('EVAL', script, '1', key), bulks('b', '0.5'))
    })
  },
)

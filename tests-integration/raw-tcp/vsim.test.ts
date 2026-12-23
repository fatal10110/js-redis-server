import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * VSIM (#348), captured from redis-server 8.0.0, the only profile that has it.
 * Without TRUTH a real server searches a graph with random levels, which leaves
 * the order of equal scores open: the tests that depend on it say TRUTH. A
 * COUNT or EF near INT64_MAX crashes a real 8.0.0: never send one here.
 */
const testRunner = new TestRunner()

const WRONG_TYPE =
  '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n'
const ARITY = "-ERR wrong number of arguments for 'VSIM' command\r\n"
const BAD_VECTOR = '-ERR invalid vector specification\r\n'
const SYNTAX = '-ERR syntax error in VSIM command\r\n'

const bulk = (text: string) => `$${text.length}\r\n${text}\r\n`
const bulks = (...texts: string[]) =>
  `*${texts.length}\r\n${texts.map(bulk).join('')}`

function floats(...values: number[]): Buffer {
  const blob = Buffer.alloc(values.length * 4)
  values.forEach((value, i) => blob.writeFloatLE(value, i * 4))
  return blob
}

/** `1 2 3` as `VALUES 3 1 2 3`. */
function values(vector: string): string[] {
  const components = vector.split(' ')
  return ['VALUES', String(components.length), ...components]
}

describe(
  `VSIM (${testRunner.getBackendName()}, ${activeProfile})`,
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
      args: (string | Buffer)[],
    ): Promise<string> {
      on.write(commandFrame(...args))
      return (await on.readRawFrame()).toString('latin1')
    }
    const reply = (...args: (string | Buffer)[]) => exchange(conn, args)
    const reply3 = (...args: (string | Buffer)[]) => exchange(resp3, args)

    /** A new set of `elements`, each VADDed with `options`. */
    async function setOf(
      elements: Record<string, string>,
      { reduce = [], options = [] }: Record<string, string[]> = {},
    ): Promise<string> {
      const key = `vsim:${randomKey()}`
      for (const [element, vector] of Object.entries(elements)) {
        const add = [key, ...reduce, ...values(vector), element, ...options]
        assert.strictEqual(await reply('VADD', ...add), ':1\r\n')
      }
      return key
    }

    /** Four directions around [1, 0]. */
    const compass = () => setOf({ a: '1 0', b: '0 1', c: '-1 0', d: '1 1' })

    test('ranks the elements by similarity to a vector', async () => {
      const key = await compass()
      const ranked = bulks('a', 'd', 'b', 'c')
      assert.strictEqual(await reply('VSIM', key, ...values('1 0')), ranked)
      assert.strictEqual(
        await reply('vsim', key, 'fp32', floats(1, 0), 'truth', 'nothread'),
        ranked,
      )
      assert.strictEqual(await reply3('VSIM', key, ...values('1 0')), ranked)
    })

    test('WITHSCORES adds the scores, a map on RESP3', async () => {
      const key = await compass()
      assert.strictEqual(
        await reply('VSIM', key, ...values('1 0'), 'WITHSCORES'),
        bulks('a', '1', 'd', '0.8535533845424652', 'b', '0.5', 'c', '0'),
      )
      const near = [...values('1 0'), 'withscores', 'EPSILON']
      assert.strictEqual(
        await reply3('VSIM', key, ...near, '1'),
        '%3\r\n$1\r\na\r\n,1\r\n$1\r\nd\r\n,0.8535533845424652\r\n' +
          '$1\r\nb\r\n,0.5\r\n',
      )
      const opposite = await setOf({ c: '-1 0' })
      assert.strictEqual(await reply3('VSIM', opposite, ...near, '1'), '%0\r\n')
      assert.strictEqual(await reply('VSIM', opposite, ...near, '1'), '*0\r\n')
    })

    test('ELE searches with the stored vector of an element', async () => {
      const key = await compass()
      assert.strictEqual(
        await reply('VSIM', key, 'ele', 'd', 'WITHSCORES', 'TRUTH'),
        bulks(
          ...['d', '1', 'a', '0.8535534143447876'],
          ...['b', '0.8535534143447876', 'c', '0.1464465856552124'],
        ),
      )
      assert.strictEqual(
        await reply('VSIM', key, 'ELE', 'x', 'FOO'),
        '-ERR element not found in set\r\n',
      )
    })

    describe('scores are the float32 results of', () => {
      const v = '0.3 -1.7 2.5 0.01 4 -5.5 6.25 0.7 -9.1'
      const w = '1.1 2.2 -3.3 4.4 0.5 -0.6 7.7 8.8 -0.9'
      const query = values('1 2 3 4 5 6 7 8 9')

      for (const [option, byVector, byElement] of [
        [
          'NOQUANT',
          ['w', '0.787699282169342', 'v', '0.4086986780166626'],
          ['v', '1', 'w', '0.6594175100326538'],
        ],
        [
          'Q8',
          ['w', '0.7874882519245148', 'v', '0.40864235162734985'],
          ['v', '1', 'w', '0.6588709950447083'],
        ],
        [
          'BIN',
          ['v', '0.6666666567325592', 'w', '0.6666666567325592'],
          ['v', '1', 'w', '0.7777777761220932'],
        ],
      ] as const) {
        test(option, async () => {
          const key = await setOf({ v, w }, { options: [option] })
          assert.strictEqual(
            await reply('VSIM', key, ...query, 'WITHSCORES', 'TRUTH'),
            bulks(...byVector),
          )
          assert.strictEqual(
            await reply('VSIM', key, 'ELE', 'v', 'WITHSCORES'),
            bulks(...byElement),
          )
        })
      }

      test('REDUCE, for a query of either dimension', async () => {
        const key = await setOf(
          { x: '1 2 3 4', y: '4 3 2 1' },
          { reduce: ['REDUCE', '2'] },
        )
        const search = (...query: string[]) =>
          reply('VSIM', key, ...query, 'WITHSCORES')
        assert.strictEqual(
          await search(...values('1 2 3 4')),
          bulks('x', '0.9993990957736969', 'y', '0.9621394276618958'),
        )
        assert.strictEqual(
          await search(...values('1 2')),
          bulks('y', '0.8038626313209534', 'x', '0.6312134265899658'),
        )
        assert.strictEqual(
          await search('ELE', 'x'),
          bulks('x', '0.9996994733810425', 'y', '0.9624173641204834'),
        )
        assert.strictEqual(
          await search(...values('1 2 3')),
          '-ERR Input dimension mismatch for projection - got 3 but projection expects 4\r\n',
        )
      })

      test('a zero vector and one that is not finite', async () => {
        const key = await setOf(
          { a: '1 0', b: '0 1', c: 'inf 1' },
          { options: ['NOQUANT'] },
        )
        const search = (vector: string, ...options: string[]) =>
          reply(
            ...['VSIM', key, ...values(vector), 'WITHSCORES', 'TRUTH'],
            ...options,
          )
        assert.strictEqual(
          await search('0 0'),
          bulks('a', '0.5', 'b', '0.5', 'c', 'nan'),
        )
        assert.strictEqual(
          await search('1 0', 'EPSILON', '0.5'),
          bulks('a', '1'),
        )
        assert.strictEqual(
          await search('inf 1'),
          bulks('a', 'nan', 'b', 'nan', 'c', 'nan'),
        )
      })
    })

    test('answers 10 elements, or COUNT', async () => {
      const elements: Record<string, string> = {}
      for (let i = 0; i < 12; i++) elements[`e${i}`] = `10 ${i}`
      const names = Object.keys(elements)
      const key = await setOf(elements, { options: ['NOQUANT'] })
      const search = (...options: string[]) =>
        reply('VSIM', key, ...values('1 0'), 'TRUTH', ...options)
      assert.strictEqual(await search(), bulks(...names.slice(0, 10)))
      assert.strictEqual(await search('COUNT', '3'), bulks('e0', 'e1', 'e2'))
      assert.strictEqual(await search('COUNT', '100000'), bulks(...names))
      assert.strictEqual(
        await search('COUNT', '3', 'EF', '5000000', 'COUNT', '1'),
        bulks('e0'),
      )
    })

    test('TRUTH ranks equal scores oldest first, among the EF newest', async () => {
      const same = '1 0'
      const key = await setOf({ e1: same, e2: same, e3: same })
      const search = (...options: string[]) =>
        reply('VSIM', key, ...values(same), 'TRUTH', ...options)
      assert.strictEqual(await search(), bulks('e1', 'e2', 'e3'))
      assert.strictEqual(await search('COUNT', '1'), bulks('e1'))
      assert.strictEqual(await search('COUNT', '1', 'EF', '2'), bulks('e2'))
      assert.strictEqual(await search('COUNT', '1', 'EF', '1'), bulks('e3'))
      assert.strictEqual(
        await search('COUNT', '2', 'EF', '1'),
        bulks('e2', 'e3'),
      )

      // A replaced vector is the newest.
      assert.strictEqual(
        await reply('VADD', key, ...values(same), 'e1'),
        ':0\r\n',
      )
      assert.strictEqual(await search(), bulks('e2', 'e3', 'e1'))
    })

    test('EPSILON drops what is farther away', async () => {
      const key = await compass()
      const search = (epsilon: string) =>
        reply('VSIM', key, ...values('1 0'), 'EPSILON', epsilon)
      assert.strictEqual(await search('0.5'), bulks('a', 'd'))
      assert.strictEqual(await search('1'), bulks('a', 'd', 'b'))
      assert.strictEqual(await search('inf'), bulks('a', 'd', 'b', 'c'))
    })

    describe('errors', () => {
      test('the key comes before the rest of the arguments', async () => {
        const string = `vsim:${randomKey()}`
        await reply('SET', string, 'x')
        const missing = `vsim:${randomKey()}`
        for (const short of [[], [missing], [string, 'ELE']]) {
          assert.strictEqual(await reply('vsim', ...short), ARITY)
        }
        const garbage = ['garbage', 'x', 'FOO', 'WITHSCORES']
        assert.strictEqual(await reply('VSIM', missing, ...garbage), '*0\r\n')
        assert.strictEqual(await reply3('VSIM', missing, ...garbage), '*0\r\n')
        assert.strictEqual(await reply('VSIM', string, ...garbage), WRONG_TYPE)
      })

      test('a malformed vector', async () => {
        const key = await compass()
        for (const query of [
          ['FP16', 'x'],
          ['FP32', 'abc'],
          ['VALUES', 'x', '1'],
          ['VALUES', '-1', '1'],
          ['VALUES', '2', '1'],
          ['VALUES', '2', '1', 'nan'],
          ['REDUCE', '2', 'VALUES', '2', '1', '0'],
        ]) {
          assert.strictEqual(await reply('VSIM', key, ...query), BAD_VECTOR)
        }
        assert.strictEqual(
          await reply('VSIM', key, ...values('1 2 3'), 'FOO'),
          '-ERR Vector dimension mismatch - got 3 but set has 2\r\n',
        )
      })

      test('options, the first refused one', async () => {
        const key = await compass()
        const search = (...options: string[]) =>
          reply('VSIM', key, 'ELE', 'a', ...options)
        for (const [option, ...refused] of [
          ['COUNT', '0', '-1', 'x', '1.5'],
          ['EF', '0', '-1', 'x'],
          ['FILTER-EF', '0', 'x'],
          ['EPSILON', '0', '-1', 'nan', 'x'],
        ]) {
          for (const value of refused) {
            assert.strictEqual(
              await search(option.toLowerCase(), value, 'FOO'),
              `-ERR invalid ${option}\r\n`,
            )
          }
          assert.strictEqual(await search(option), SYNTAX)
        }
        assert.strictEqual(await search('WITHSCORES', '1'), SYNTAX)
        assert.strictEqual(await search('WITHATTRIBS'), SYNTAX)
        assert.strictEqual(await search('FOO', 'COUNT', '0'), SYNTAX)
        assert.strictEqual(
          await search('FILTER-EF', '1', 'COUNT', '1'),
          bulks('a'),
        )
      })
    })

    test('in a transaction and in a script', async () => {
      const key = await compass()
      assert.strictEqual(await reply('MULTI'), '+OK\r\n')
      assert.strictEqual(await reply('VSIM', key), '+QUEUED\r\n')
      const search = ['VSIM', key, 'ELE', 'a', 'WITHSCORES', 'COUNT', '1']
      assert.strictEqual(await reply(...search), '+QUEUED\r\n')
      assert.strictEqual(
        await reply('EXEC'),
        `*2\r\n${ARITY}${bulks('a', '1')}`,
      )

      const call =
        "redis.call('VSIM', KEYS[1], 'ELE', 'a', 'WITHSCORES', 'COUNT', '1')"
      for (const script of [
        `return ${call}`,
        `redis.setresp(3) return ${call}`,
      ]) {
        assert.strictEqual(
          await reply('EVAL_RO', script, '1', key),
          bulks('a', '1'),
        )
      }
      assert.strictEqual(
        await reply('EVAL', "return redis.pcall('VSIM', KEYS[1])", '1', key),
        ARITY,
      )
    })
  },
)

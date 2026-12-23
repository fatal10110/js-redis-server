import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'

/**
 * VSIM ... FILTER (#349), captured from redis-server 8.0.0. Without TRUTH a
 * real server searches a graph with random levels and may give up before it
 * finds a match, so the searches say TRUTH. CI runs the newest 8.0 patch: what
 * a patch changed is in tests/vsim-filter.test.ts.
 */
const testRunner = new TestRunner()

const SYNTAX = '-ERR syntax error in VSIM command\r\n'
const refused = (near: string) =>
  `-ERR syntax error in FILTER expression near: ${near}\r\n`

const bulk = (text: string) => `$${text.length}\r\n${text}\r\n`
const bulks = (...texts: string[]) =>
  `*${texts.length}\r\n${texts.map(bulk).join('')}`

/** From the nearest to `VALUES 2 1 0` to the farthest. */
const ELEMENTS = [
  [
    'a',
    '1',
    '0',
    '{"n":1,"s":"x","b":true,"arr":[1,"two"],"o":{"p":1},"e":""}',
  ],
  ['b', '1', '1', '{"n":5,"s":"y","b":false,"arr":[],"sp":" 5","hx":"0x10"}'],
  ['c', '0', '1', undefined],
  ['d', '-1', '1', 'notjson'],
  ['g', '-1', '0', '{"n":9,"n":2} trailing'],
] as const

describe(
  `VSIM FILTER (${testRunner.getBackendName()}, ${activeProfile})`,
  { skip: activeProfile !== 'redis-8.0' && 'Redis 8.0 only' },
  () => {
    const key = `vsim-filter:${randomKey()}`
    let conn: RawRedisConnection
    let resp3: RawRedisConnection

    before(async () => {
      const port = await testRunner.setupRawStandalone()
      conn = await RawRedisConnection.connect('127.0.0.1', port)
      resp3 = await RawRedisConnection.connect('127.0.0.1', port)
      await exchange(resp3, ['HELLO', '3'])
      for (const [element, x, y, attributes] of ELEMENTS) {
        const add = ['VADD', key, 'VALUES', '2', x, y, element]
        if (attributes) add.push('SETATTR', attributes)
        assert.strictEqual(await reply(...add), ':1\r\n')
      }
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

    const search = (...options: (string | Buffer)[]) => [
      ...['VSIM', key, 'VALUES', '2', '1', '0', 'TRUTH'],
      ...options,
    ]
    const filter = (expression: string | Buffer) =>
      reply(...search('FILTER', expression))

    /** Each expression with the elements it keeps, one letter each. */
    async function keeps(expected: Record<string, string>): Promise<void> {
      for (const [expression, elements] of Object.entries(expected)) {
        assert.strictEqual(
          await filter(expression),
          bulks(...elements),
          expression,
        )
      }
    }

    test('comparisons', () =>
      keeps({
        '.n == 1': 'a',
        '.n != 1': 'bg',
        '.n > 5': 'g',
        '.n >= 5': 'bg',
        '.n < 5': 'a',
        '.n <= 5': 'ab',
        '1 < .n': 'bg',
        '.s == "x"': 'a',
        ".s != 'x'": 'b',
        '.b == 1': 'a',
        '.b': 'a',
        '!.b': 'b',
        '.n == -1': '',
        '.n==1e0': 'a',
      }))

    test('and, or, not and parentheses', () =>
      keeps({
        '.n == 1 or .n == 5': 'ab',
        '.n == 1 || .n == 5': 'ab',
        '.n > 1 and .s == "y"': 'b',
        '.n > 1 && .s == "y"': 'b',
        'not (.n == 1)': 'bg',
        '!(.n == 1)': 'bg',
        'not .n == 1': '',
        // `and` binds tighter than `or`.
        '.n == 1 or .n == 5 and .s == "x"': 'a',
        '(.n == 1 or .n == 5) and .s == "y"': 'b',
      }))

    test('an element without the attribute is left out', () =>
      keeps({
        1: 'abdg',
        0: '',
        '.missing': '',
        'not .missing': '',
        '.missing == 1 or 1': '',
        '1 or .missing': '',
        '.s == "x" or 1': 'ab',
        '.o': '',
        '.': '',
        '1 or .': '',
        '.p': '',
      }))

    test('arithmetic', () =>
      keeps({
        '.n + 4 == 5': 'a',
        '.n * 2 - 1 == 9': 'b',
        '.n / 2 == 2.5': 'b',
        '.n % 5 == 0': 'b',
        '.n ** 2 == 25': 'b',
        '2 ** 3 ** 2 == 512': 'abdg',
        // The last bit is that of C pow().
        '.n ** -4 == 0.0016': 'b',
        '10 ** -5 == 0.00001': 'abdg',
        '10 ** 2.5 == 316.22776601683796': 'abdg',
        '(-8) ** -3 == -0.001953125': 'abdg',
        '2 + 3 * 4 == 14': 'abdg',
        '1 / 0 > 1e300': 'abdg',
        // NaN is true, and equals nothing.
        '1 % 0': 'abdg',
        '1 % 0 == 1 % 0': '',
        '(1 % 0) ** 0 == 1 and 1 ** (1 % 0) == 1': 'abdg',
        '(-1) ** (1 / 0) == 1': 'abdg',
        // A minus after a letter belongs to the name, after a value it subtracts.
        '.n -1 == 0': 'a',
        '.n-1 == 0': '',
        '1 -1 == 0': 'abdg',
        '(1) -1 == 0': 'abdg',
        '1 - -1 == 2': 'abdg',
      }))

    test('in looks for an equal item of a tuple', () =>
      keeps({
        '.s in ["x", "z"]': 'a',
        '.n in [1, 9]': 'ag',
        '.n in[ 5 ,]': 'b',
        '.n in []': '',
        '"two" in .arr': 'a',
        '.n in .arr': 'a',
        '.arr': 'ab',
        '"1" in [1]': 'abdg',
        '"ab" in "xaby"': '',
        'not (.s in ["x"])': 'b',
      }))

    test('strings as numbers', () =>
      keeps({
        '.sp == 5': 'b',
        '.hx == 16': 'b',
        '"5" + "5" == 10': 'abdg',
        '.s == 0': 'ab',
        '"inf" > 1': 'abdg',
        '"nan" != "nan" + 0': 'abdg',
        '"nan" == "nan"': 'abdg',
        '[1] == [2]': 'abdg',
        '""': '',
        '[]': 'abdg',
        '.e or 0': '',
        [`"${'0'.repeat(126)}1" == 1`]: 'abdg',
        '"a\\"b" == \'a\\"b\'': 'abdg',
        '"\\n" == "n"': '',
      }))

    test('compiles any order that leaves one value', () =>
      keeps({
        '1 0 -': 'abdg',
        '== .n 5': 'b',
        '()1': 'abdg',
        '1 (- 1)': '',
      }))

    test('a malformed expression', async () => {
      for (const [expression, near] of [
        // The tokenizer tells where it stopped.
        ['.n = 1', ' 1'],
        ['.n ~ 1', '~ 1'],
        ['1 and . n', '. n'],
        ['1 == foo && 1', ' && 1'],
        ['.n == 1e+3', '+3'],
        ['0x10 == 16', '10 == 16'],
        ['1.2.3 == 1', ' == 1'],
        ['1 in [a]', 'a]'],
        ['1 in [[1]]', '[1]]'],
        ['1 in [-]', ']'],
        ['1 in [1 2]', '2]'],
        ['1 in [,]', ',]'],
        ['- 1', '- 1'],
        // Stopped at the end, or refused by the compiler: all of it.
        ['foo', 'foo'],
        ['.n == true', '.n == true'],
        ['.n AND 1', ' 1'],
        ['.n == "x', '.n == "x'],
        ['1 in [1', '1 in [1'],
        ['(', '('],
        ['(1', '(1'],
        ['1)', '1)'],
        ['1 +', '1 +'],
        ['1 2', '1 2'],
        ['.n.s', '.n.s'],
        ['!!1', '!!1'],
        ['', ''],
        ['   ', '   '],
        // Line ends would break the reply, a NUL ends the expression.
        ['(\r\nx', '(  x'],
        ['(\r\n', '('],
        ['(\0abc', '('],
        ['foo\0abc', ''],
      ]) {
        assert.strictEqual(await filter(expression), refused(near), expression)
      }
      assert.strictEqual(
        await filter(Buffer.from('.n == \xe9\xff', 'latin1')),
        refused('\xe9\xff'),
      )
    })

    test('with the other options', async () => {
      assert.strictEqual(
        await reply(...search('filter', '.n > 1', 'COUNT', '1')),
        bulks('b'),
      )
      assert.strictEqual(
        await reply(...search('FILTER', '.n > 1', 'FILTER-EF', '1')),
        bulks('b', 'g'),
      )
      assert.strictEqual(
        await reply(...search('FILTER', '.n == 1', 'FILTER', '.n == 5')),
        bulks('b'),
      )
      assert.strictEqual(await reply(...search('FILTER')), SYNTAX)
      assert.strictEqual(
        await reply(...search('FILTER', '(', 'FILTER', '1')),
        refused('('),
      )
      assert.strictEqual(
        await reply(...search('FILTER', '(', 'COUNT', '0')),
        refused('('),
      )
      assert.strictEqual(
        await reply(...search('COUNT', '0', 'FILTER', '(')),
        '-ERR invalid COUNT\r\n',
      )
      assert.strictEqual(
        await reply('VSIM', `${key}:none`, 'ELE', 'a', 'FILTER', '('),
        '*0\r\n',
      )
    })

    test('without TRUTH', async () => {
      const args = ['VSIM', key, 'ELE', 'a', 'FILTER', '.n > 1']
      assert.strictEqual(await reply(...args), bulks('b', 'g'))
    })

    test('WITHSCORES', async () => {
      const scored = search('WITHSCORES', 'FILTER', '.n > 1')
      assert.strictEqual(
        await reply(...scored),
        bulks('b', '0.8535533845424652', 'g', '0'),
      )
      assert.strictEqual(
        await exchange(resp3, scored),
        `%2\r\n${bulk('b')},0.8535533845424652\r\n${bulk('g')},0\r\n`,
      )
      const nothing = search('WITHSCORES', 'FILTER', '0')
      assert.strictEqual(await reply(...nothing), '*0\r\n')
      assert.strictEqual(await exchange(resp3, nothing), '%0\r\n')
    })

    test('in a transaction and in a script', async () => {
      assert.strictEqual(await reply('MULTI'), '+OK\r\n')
      assert.strictEqual(await filter('.n == 5'), '+QUEUED\r\n')
      assert.strictEqual(await filter('('), '+QUEUED\r\n')
      assert.strictEqual(
        await reply('EXEC'),
        `*2\r\n${bulks('b')}${refused('(')}`,
      )

      const script =
        "return redis.pcall('VSIM', KEYS[1], 'ELE', 'a', 'FILTER', ARGV[1])"
      const run = (expression: string) =>
        reply('EVAL', script, '1', key, expression)
      assert.strictEqual(await run('.n == 5'), bulks('b'))
      assert.strictEqual(await run('('), refused('('))
    })
  },
)

import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { createRedisSessionHarness } from './core-session-test-helpers'

// How redis-server 8.0.0 reads the attributes of an element, with cJSON, and a
// number. 8.0.1 changed both, so no later server can check it. The rest is in
// tests-integration/raw-tcp/vsim-filter.test.ts.
describe('VSIM FILTER as redis-server 8.0.0 has it (#349)', () => {
  const { server, session } = createRedisSessionHarness()

  const run = async (...[name, ...args]: (string | Buffer)[]) => {
    const { value } = await session.execute(
      name.toString(),
      args.map(arg => Buffer.from(arg)),
    )
    return value
  }

  /** Whether an element with `attributes` passes the filter. */
  async function passes(
    attributes: string,
    expression: string,
  ): Promise<boolean> {
    // One character per byte.
    const bytes = (text: string) => Buffer.from(text, 'latin1')
    await run('vsetattr', 'k', 'e', bytes(attributes))
    const value = await run(
      ...['vsim', 'k', 'ele', 'e', 'filter', bytes(expression)],
    )
    assert.ok(value.kind === 'array' && value.items, expression)
    return value.items.length === 1
  }

  async function check(
    cases: [attributes: string, expression: string, expected: boolean][],
  ): Promise<void> {
    for (const [attributes, expression, expected] of cases) {
      assert.strictEqual(
        await passes(attributes, expression),
        expected,
        `${attributes.slice(0, 80)} FILTER ${expression}`,
      )
    }
  }

  before(() => run('vadd', 'k', 'values', '2', '1', '0', 'e'))
  after(() => server.close())

  test('a name matches in any case, the first one', () =>
    check([
      ['{"n":1,"N":7}', '.N == 1', true],
      ['{"N":7,"n":1}', '.n == 7', true],
      ['{"n":1,"n":2}', '.n == 1', true],
      ['{"a-B_1":1}', '.A-b_1', true],
      [`{"${'x'.repeat(127)}":1}`, `.${'x'.repeat(127)}`, true],
      [`{"${'x'.repeat(128)}":1}`, `.${'x'.repeat(128)}`, false],
      ['{"n\\u0000x":1}', '.n', true],
      ['{"":1}', '.', false],
    ]))

  test('a value no expression can hold leaves the element out', () =>
    check([
      ['{"z":null}', '!.z', false],
      ['{"z":{}}', '1 or .z', false],
      ['{"z":[[1]]}', '.z', false],
      ['{"z":[1,true]}', '.z', false],
      ['{"z":[1,"a"]}', '.z', true],
    ]))

  test('all of the JSON has to be well-formed, up to its end', () =>
    check([
      ['{"n":1,"x":tru}', '.n', false],
      ['{"n":1,}', '.n', false],
      ['{"n":1', '.n', false],
      ['{"n":1 "x":1}', '.n', false],
      ['{"n" 1}', '.n', false],
      ['{n:1}', '.n', false],
      ['{"n":1,"x":[1,]}', '.n', false],
      ['{"n":1}}}', '.n', true],
      ['\xef\xbb\xbf \x01{ "n" : 1 , "x" : [ ] }', '.n', true],
      ['[{"n":1}]', '.n', false],
      ['"n"', '.n', false],
      [`{"n":1,"x":${'['.repeat(999)}${']'.repeat(999)}}`, '.n', true],
      [`{"n":1,"x":${'['.repeat(1000)}${']'.repeat(1000)}}`, '.n', false],
    ]))

  test('numbers', () =>
    check([
      ['{"n":01}', '.n == 1', true],
      ['{"n":1.}', '.n == 1', true],
      ['{"n":-.5e+1}', '.n == -5', true],
      ['{"n":1e}', '1', true],
      ['{"n":1e}', '.n', false],
      ['{"n":+1}', '.n', false],
      ['{"n":-}', '.n', false],
      ['{"n":1e999}', '.n == 1 / 0', true],
      [`{"n":${'0'.repeat(62)}1}`, '.n == 1', true],
      [`{"n":${'0'.repeat(63)}1}`, '.n == 0', false],
    ]))

  test('a literal of more than 63 characters is refused', async () => {
    const digits = '0'.repeat(62)
    assert.strictEqual(await passes('{}', `${digits}1 == 1`), true)
    const value = await run(
      ...['vsim', 'k', 'ele', 'e', 'filter', `${digits}12 == 12`],
    )
    assert.ok(value.kind === 'error')
    assert.strictEqual(
      value.message,
      'syntax error in FILTER expression near: 2 == 12',
    )
  })

  test('strings', () =>
    check([
      ['{"s":"\\u0041\\/\\u00e9"}', '.s == "A/\xc3\xa9"', true],
      ['{"s":"\\ud83d\\ude00"}', '.s == "\xf0\x9f\x98\x80"', true],
      ['{"s":"\\ud83dxxxxxx"}', '1 or .s', false],
      ['{"s":"\\ude00"}', '1 or .s', false],
      ['{"s":"\\ud83d\\u0041"}', '1 or .s', false],
      ['{"s":"\\u41"}', '1 or .s', false],
      ['{"s":"\\x"}', '1 or .s', false],
      ['{"s":"a\\u0000b"}', '.s == "a"', true],
      ['{"s":"a\\uzzzzb"}', '.s == "a"', true],
      ['{"s":"a\nb\xff"}', '.s == "a\nb\xff"', true],
      [`{"s":"${'0'.repeat(127)}1"}`, '.s == 0', true],
    ]))
})

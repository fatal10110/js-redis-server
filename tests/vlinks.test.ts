import assert from 'node:assert'
import { after, describe, test } from 'node:test'

import { createRedisSessionHarness } from './core-session-test-helpers'

// How the mock stands in for the links of a graph it does not have, which no
// real server answers alike. What a real server also replies is in
// tests-integration/raw-tcp/vlinks.test.ts.
describe('VLINKS approximates the graph (#350)', () => {
  const { server, session } = createRedisSessionHarness()
  after(() => server.close())

  const run = async (...[name, ...args]: string[]) => {
    const { value } = await session.execute(
      name,
      args.map(arg => Buffer.from(arg)),
    )
    return value
  }

  /** The names on each level. */
  async function links(key: string, element: string): Promise<string[][]> {
    const value = await run('vlinks', key, element)
    assert.ok(value.kind === 'array' && value.items)
    return value.items.map(level => {
      assert.ok(level.kind === 'array' && level.items)
      return level.items.map(item => ('value' in item ? `${item.value}` : ''))
    })
  }

  test('one level, the nearest element first, without the element', async () => {
    for (const [element, x, y] of [
      ['opposite', '-1', '0'],
      ['near', '2', '1'],
      ['a', '1', '0'],
      ['orthogonal', '0', '1'],
      ['same', '1', '0'],
    ]) {
      await run('vadd', 'k', 'values', '2', x, y, element)
    }
    assert.deepStrictEqual(await links('k', 'a'), [
      ['same', 'near', 'orthogonal', 'opposite'],
    ])
  })

  test('at most 2 * M neighbors, what a real level 0 holds', async () => {
    for (let i = 0; i < 40; i++) {
      const vector = ['values', '2', '100', String(i)]
      await run('vadd', 'm4', ...vector, `e${i}`, 'noquant', 'm', '4')
      await run('vadd', 'm16', ...vector, `e${i}`, 'noquant')
    }
    assert.deepStrictEqual(await links('m4', 'e0'), [
      ['e1', 'e2', 'e3', 'e4', 'e5', 'e6', 'e7', 'e8'],
    ])
    assert.strictEqual((await links('m16', 'e0'))[0].length, 32)
  })
})

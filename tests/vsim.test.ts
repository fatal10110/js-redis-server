import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { createRedisSessionHarness } from './core-session-test-helpers'

// What a later 8.0 patch answers differently, so that no real server of CI can
// check it. The rest is in tests-integration/raw-tcp/vsim.test.ts.
describe('VSIM as redis-server 8.0.0 has it (#348)', () => {
  const { server, session } = createRedisSessionHarness()

  const run = async (...[name, ...args]: string[]) => {
    const { value } = await session.execute(
      name,
      args.map(arg => Buffer.from(arg)),
    )
    return value
  }

  before(async () => {
    await run('vadd', 'k', 'values', '2', '1', '0', 'same')
    await run('vadd', 'k', 'values', '2', '0', '1', 'orthogonal')
    await run('vadd', 'k', 'values', '2', '-1', '0', 'opposite')
  })
  after(() => server.close())

  // 8.0.4 compares half the distance.
  test('EPSILON is the largest distance, from 0 to 2', async () => {
    for (const [epsilon, expected] of [
      ['0.5', ['same']],
      ['1', ['same', 'orthogonal']],
      ['1.9', ['same', 'orthogonal']],
      ['2', ['same', 'orthogonal', 'opposite']],
    ] as const) {
      const value = await run(
        ...['vsim', 'k', 'values', '2', '1', '0', 'epsilon', epsilon],
      )
      assert.ok(value.kind === 'array' && value.items)
      const found = value.items.map(item => 'value' in item && `${item.value}`)
      assert.deepStrictEqual(found, expected, `EPSILON ${epsilon}`)
    }
  })

  // 8.0.3 has the option.
  test('WITHATTRIBS is a syntax error', async () => {
    const value = await run('vsim', 'k', 'ele', 'same', 'withattribs')
    assert.ok(value.kind === 'error')
    assert.strictEqual(value.message, 'syntax error in VSIM command')
  })
})

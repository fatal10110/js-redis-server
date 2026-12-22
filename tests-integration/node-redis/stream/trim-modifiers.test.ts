import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import type { RedisClusterType } from 'redis'
import { TestRunner } from '../../test-config'
import { randomKey } from '../../utils'

/** XADD / XTRIM trim modifiers (#700): `=` is exact, `~` whole nodes only. */
const testRunner = new TestRunner()

describe(`Stream trim modifiers (node-redis, ${testRunner.getBackendName()})`, () => {
  let redisClient: RedisClusterType

  before(async () => {
    redisClient = await testRunner.setupNodeRedisCluster()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  async function fill(key: string, count: number): Promise<void> {
    for (let ms = 1; ms <= count; ms++) {
      await redisClient.xAdd(key, `${ms}-1`, { f: 'v' })
    }
  }

  test('XTRIM = trims exactly', async () => {
    const key = randomKey()
    await fill(key, 5)
    const exact = { strategyModifier: '=' } as const
    assert.strictEqual(await redisClient.xTrim(key, 'MAXLEN', 3, exact), 2)
    assert.strictEqual(await redisClient.xTrim(key, 'MINID', 5, exact), 2)
    assert.deepStrictEqual(await redisClient.xRange(key, '-', '+'), [
      { id: '5-1', message: { f: 'v' } },
    ])
  })

  test('XADD = trims exactly', async () => {
    const key = randomKey()
    await fill(key, 3)
    const id = await redisClient.xAdd(
      key,
      '4-1',
      { f: 'v' },
      { TRIM: { strategy: 'MAXLEN', strategyModifier: '=', threshold: 2 } },
    )
    assert.strictEqual(id, '4-1')
    assert.strictEqual(await redisClient.xLen(key), 2)
  })

  test('XADD ~ and XTRIM ~ LIMIT remove whole nodes', async () => {
    const key = randomKey()
    await fill(key, 101)
    assert.strictEqual(
      await redisClient.xTrim(key, 'MAXLEN', 10, {
        strategyModifier: '~',
        LIMIT: 99,
      }),
      0,
    )
    await redisClient.xAdd(
      key,
      '102-1',
      { f: 'v' },
      { TRIM: { strategy: 'MAXLEN', strategyModifier: '~', threshold: 2 } },
    )
    assert.strictEqual(await redisClient.xLen(key), 2)
  })
})

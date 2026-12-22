import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import { Cluster } from 'ioredis'
import { TestRunner } from '../../test-config'
import { randomKey } from '../../utils'

/** XADD / XTRIM trim modifiers (#700): `=` is exact, `~` whole nodes only. */
const testRunner = new TestRunner()

describe(`Stream trim modifiers (${testRunner.getBackendName()})`, () => {
  let redisClient: Cluster

  before(async () => {
    redisClient = await testRunner.setupIoredisCluster('stream-trim-modifiers')
  })

  after(async () => {
    await testRunner.cleanup()
  })

  async function fill(key: string, count: number): Promise<void> {
    for (let ms = 1; ms <= count; ms++) {
      await redisClient.xadd(key, `${ms}-1`, 'f', 'v')
    }
  }

  test('XTRIM = trims exactly', async () => {
    const key = randomKey()
    await fill(key, 5)
    assert.strictEqual(await redisClient.xtrim(key, 'MAXLEN', '=', 3), 2)
    assert.strictEqual(await redisClient.xtrim(key, 'MINID', '=', '5'), 2)
    assert.deepStrictEqual(await redisClient.xrange(key, '-', '+'), [
      ['5-1', ['f', 'v']],
    ])
  })

  test('XADD = trims exactly', async () => {
    const key = randomKey()
    await fill(key, 3)
    assert.strictEqual(
      await redisClient.xadd(key, 'MAXLEN', '=', 2, '4-1', 'f', 'v'),
      '4-1',
    )
    assert.strictEqual(await redisClient.xlen(key), 2)
  })

  test('XADD ~ and XTRIM ~ LIMIT remove whole nodes', async () => {
    const key = randomKey()
    await fill(key, 101)
    assert.strictEqual(
      await redisClient.xtrim(key, 'MAXLEN', '~', 10, 'LIMIT', 99),
      0,
    )
    await redisClient.xadd(key, 'MAXLEN', '~', 2, '102-1', 'f', 'v')
    assert.strictEqual(await redisClient.xlen(key), 2)
  })
})

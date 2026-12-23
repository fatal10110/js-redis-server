import { RedisClientType } from 'redis'
import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { randomKey } from '../utils'
import { errorWithMessage } from '../../tests/shared-test-helpers'

const testRunner = new TestRunner()

describe('SWAPDB command integration (node-redis, standalone)', () => {
  let client: RedisClientType

  before(async () => {
    client = await testRunner.setupNodeRedisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('swaps two databases under the connected client', async () => {
    const key = randomKey()

    // Databases no other suite selects.
    await client.select(8)
    await client.set(key, 'eight', { expiration: { type: 'EX', value: 1000 } })

    assert.strictEqual(await client.swapDb(8, 9), 'OK')
    assert.strictEqual(await client.get(key), null)

    await client.select(9)
    assert.strictEqual(await client.get(key), 'eight')
    const ttl = await client.ttl(key)
    assert.ok(ttl > 990 && ttl <= 1000, `expected ttl ~1000, got ${ttl}`)
    await client.select(0)
  })

  test('errors on a database index out of range', async () => {
    await assert.rejects(
      client.swapDb(0, 99),
      errorWithMessage('ERR DB index is out of range'),
    )
  })
})

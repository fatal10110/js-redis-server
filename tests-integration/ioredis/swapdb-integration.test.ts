import { Redis, type Cluster } from 'ioredis'
import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { TestRunner } from '../test-config'
import { connectToSlotOwner, randomKey } from '../utils'
import { errorWithMessage } from '../../tests/shared-test-helpers'

const testRunner = new TestRunner()

describe('SWAPDB command integration (standalone)', () => {
  let client: Redis | undefined

  before(async () => {
    client = await testRunner.setupIoredisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('swaps two databases under the connected client', async () => {
    const key = randomKey()

    // Databases no other suite selects.
    await client!.select(8)
    await client!.set(key, 'eight', 'EX', 1000)

    assert.strictEqual(await client!.swapdb(8, 9), 'OK')
    assert.strictEqual(await client!.get(key), null)

    await client!.select(9)
    assert.strictEqual(await client!.get(key), 'eight')
    const ttl = await client!.ttl(key)
    assert.ok(ttl > 990 && ttl <= 1000, `expected ttl ~1000, got ${ttl}`)
    await client!.select(0)
  })

  test('errors on a bad database index', async () => {
    await assert.rejects(
      client!.swapdb('x', 0),
      errorWithMessage('ERR invalid first DB index'),
    )
    await assert.rejects(
      client!.swapdb(0, 99),
      errorWithMessage('ERR DB index is out of range'),
    )
  })
})

describe(`SWAPDB command cluster rejection (${testRunner.getBackendName()})`, () => {
  let cluster: Cluster | undefined

  before(async () => {
    cluster = await testRunner.setupIoredisCluster('swapdb-integration')
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('rejects SWAPDB in cluster mode', async () => {
    const slotOwner = await connectToSlotOwner(cluster!, randomKey())

    try {
      await assert.rejects(
        slotOwner.swapdb(0, 1),
        errorWithMessage('ERR SWAPDB is not allowed in cluster mode'),
      )
    } finally {
      slotOwner.disconnect()
    }
  })
})

import { test, describe } from 'node:test'
import assert from 'node:assert'
import { createIoredisMock, createNodeRedisMock } from '../../src/index'

// #712: both socketless factories take `compatibility`, as createRedisMock()
// and createInMemoryClient() do. EXPIRETIME is new in redis 7.0; the wordings
// are those of redis 6.2.14.

const UNKNOWN_COMMAND = {
  message:
    /^ERR unknown command `expiretime`, with args beginning with: `missing`, $/i,
}

describe('createNodeRedisMock — compatibility', () => {
  test('standalone, and its duplicates', async () => {
    const client = await createNodeRedisMock({ compatibility: 'redis-6.2' })
    const duplicate = client.duplicate()
    for (const c of [client, duplicate]) {
      await assert.rejects(
        c.sendCommand(['EXPIRETIME', 'missing']),
        UNKNOWN_COMMAND,
      )
    }
    await duplicate.quit()
    await client.quit()
  })

  test('cluster', async () => {
    const cluster = await createNodeRedisMock({
      cluster: { masters: 2 },
      compatibility: 'redis-6.2',
    })
    await assert.rejects(
      cluster.sendCommand('missing', true, ['EXPIRETIME', 'missing']),
      UNKNOWN_COMMAND,
    )
    await cluster.quit()
  })

  test('the default profile has EXPIRETIME', async () => {
    const client = await createNodeRedisMock()
    assert.strictEqual(await client.sendCommand(['EXPIRETIME', 'missing']), -2)
    await client.quit()
  })
})

describe('createIoredisMock — compatibility', () => {
  test('standalone, and its duplicates', async () => {
    const redis = await createIoredisMock({ compatibility: 'redis-6.2' })
    const duplicate = redis.duplicate()
    for (const client of [redis, duplicate]) {
      await assert.rejects(client.expiretime('missing'), UNKNOWN_COMMAND)
    }
    await duplicate.quit()
    await redis.quit()
  })

  test('cluster', async () => {
    const cluster = await createIoredisMock({
      cluster: { masters: 2 },
      compatibility: 'redis-6.2',
    })
    await assert.rejects(cluster.expiretime('missing'), UNKNOWN_COMMAND)
    await cluster.quit()
  })

  test('the default profile has EXPIRETIME', async () => {
    const redis = await createIoredisMock()
    assert.strictEqual(await redis.expiretime('missing'), -2)
    await redis.quit()
  })
})

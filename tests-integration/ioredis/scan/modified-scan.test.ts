import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { Redis } from 'ioredis'
import { TestRunner } from '../../test-config'
import { randomKey } from '../../utils'

const testRunner = new TestRunner()

/** The usual clean-up loop: delete what a scan returns while it runs (#685). */
describe(`Scanning while deleting (ioredis, ${testRunner.getBackendName()})`, () => {
  let redis: Redis

  before(async () => {
    redis = await testRunner.setupIoredisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('scanStream finds every key', async () => {
    const prefix = `${randomKey()}:`
    const keys = Array.from({ length: 500 }, (_, i) => `${prefix}${i}`)
    await redis.mset(keys.flatMap(key => [key, '1']))

    const stream = redis.scanStream({ match: `${prefix}*`, count: 50 })
    for await (const batch of stream as AsyncIterable<string[]>) {
      if (batch.length > 0) await redis.del(batch)
    }
    assert.strictEqual(await redis.exists(keys), 0)
  })

  test('hscanStream, sscanStream and zscanStream find every element', async () => {
    const [hash, set, zset] = [randomKey(), randomKey(), randomKey()]
    const names = Array.from({ length: 1000 }, (_, i) => `m${i}`)
    await redis.hset(hash, Object.fromEntries(names.map(name => [name, '1'])))
    await redis.sadd(set, names)
    await redis.zadd(zset, ...names.flatMap(name => [1, name]))

    const pairs = (batch: string[]) => batch.filter((_, i) => i % 2 === 0)
    const options = { count: 100 }
    for await (const batch of redis.hscanStream(hash, options)) {
      if (batch.length > 0) await redis.hdel(hash, ...pairs(batch))
    }
    for await (const batch of redis.sscanStream(set, options)) {
      if (batch.length > 0) await redis.srem(set, batch)
    }
    for await (const batch of redis.zscanStream(zset, options)) {
      if (batch.length > 0) await redis.zrem(zset, pairs(batch))
    }
    assert.strictEqual(await redis.hlen(hash), 0)
    assert.strictEqual(await redis.scard(set), 0)
    assert.strictEqual(await redis.zcard(zset), 0)
  })
})

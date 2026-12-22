import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import { Cluster } from 'ioredis'
import { TestRunner } from '../test-config'
import { errorWithMessage, randomKey } from '../utils'

/**
 * Clients pass `Long.MAX_VALUE` as "to the end" (#704). The per-profile and
 * byte-exact rows are in `compatibility/int64-args.test.ts`.
 */
const testRunner = new TestRunner()
const MAX = '9223372036854775807'

describe(`int64 arguments through ioredis (${testRunner.getBackendName()})`, () => {
  let redis: Cluster | undefined

  before(async () => {
    redis = await testRunner.setupIoredisCluster('int64-args')
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('list and sorted set ranges reach the end', async () => {
    assert.ok(redis)
    const list = `int64-args:${randomKey()}`
    const zset = `int64-args:${randomKey()}`
    await redis.rpush(list, 'a', 'b', 'c')
    await redis.zadd(zset, 1, 'a', 2, 'b')

    assert.deepStrictEqual(await redis.lrange(list, 0, MAX), ['a', 'b', 'c'])
    assert.strictEqual(await redis.ltrim(list, 1, MAX), 'OK')
    assert.deepStrictEqual(await redis.lrange(list, 0, -1), ['b', 'c'])
    assert.strictEqual(await redis.lrem(list, MAX, 'b'), 1)
    assert.deepStrictEqual(await redis.zrange(zset, 0, MAX), ['a', 'b'])
    assert.deepStrictEqual(await redis.zrevrange(zset, 0, MAX), ['b', 'a'])
    assert.strictEqual(await redis.zremrangebyrank(zset, 0, MAX), 2)
    await assert.rejects(
      () => redis!.lrange(list, 0, '9223372036854775808'),
      errorWithMessage('ERR value is not an integer or out of range'),
    )
  })

  test('counts and bit ranges take any int64', async () => {
    assert.ok(redis)
    const set = `int64-args:${randomKey()}`
    const text = `int64-args:${randomKey()}`
    await redis.sadd(set, 'a', 'b')
    await redis.set(text, 'foobar')

    const members = await redis.srandmember(set, MAX)
    assert.deepStrictEqual(members.sort(), ['a', 'b'])
    assert.strictEqual(await redis.bitcount(text, 0, MAX), 26)
    assert.strictEqual(await redis.bitpos(text, 1, 0, MAX), 1)
  })
})

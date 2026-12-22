import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import type { RedisClientType } from 'redis'
import { TestRunner } from '../../test-config'
import { randomKey } from '../../utils'

const testRunner = new TestRunner()

/** The usual clean-up loop: delete what a scan returns while it runs (#685). */
describe(`Scanning while deleting (node-redis, ${testRunner.getBackendName()})`, () => {
  let redis: RedisClientType

  before(async () => {
    redis = await testRunner.setupNodeRedisStandalone()
  })

  after(async () => {
    await testRunner.cleanup()
  })

  /** Follows the cursor to 0, removing what each page returned. */
  async function drain<T>(
    scan: (cursor: string) => Promise<{ cursor: unknown; found: T[] }>,
    remove: (found: T[]) => Promise<unknown>,
  ): Promise<void> {
    let cursor = '0'
    do {
      const page = await scan(cursor)
      if (page.found.length > 0) await remove(page.found)
      cursor = String(page.cursor)
    } while (cursor !== '0')
  }

  test('scan finds every key', async () => {
    const prefix = `${randomKey()}:`
    const keys = Array.from({ length: 500 }, (_, i) => `${prefix}${i}`)
    await redis.mSet(keys.map(key => [key, '1'] as [string, string]))

    const options = { MATCH: `${prefix}*`, COUNT: 50 }
    await drain(
      async from => {
        const { cursor, keys: found } = await redis.scan(from, options)
        return { cursor, found }
      },
      found => redis.del(found),
    )
    assert.strictEqual(await redis.exists(keys), 0)
  })

  test('hScan, sScan and zScan find every element', async () => {
    const [hash, set, zset] = [randomKey(), randomKey(), randomKey()]
    const names = Array.from({ length: 1000 }, (_, i) => `m${i}`)
    await redis.hSet(hash, Object.fromEntries(names.map(name => [name, '1'])))
    await redis.sAdd(set, names)
    await redis.zAdd(
      zset,
      names.map(value => ({ score: 1, value })),
    )

    const options = { COUNT: 100 }
    await drain(
      async from => {
        const { cursor, entries } = await redis.hScan(hash, from, options)
        return { cursor, found: entries.map(({ field }) => field) }
      },
      found => redis.hDel(hash, found),
    )
    await drain(
      async from => {
        const { cursor, members } = await redis.sScan(set, from, options)
        return { cursor, found: members }
      },
      found => redis.sRem(set, found),
    )
    await drain(
      async from => {
        const { cursor, members } = await redis.zScan(zset, from, options)
        return { cursor, found: members.map(({ value }) => value) }
      },
      found => redis.zRem(zset, found),
    )
    assert.strictEqual(await redis.hLen(hash), 0)
    assert.strictEqual(await redis.sCard(set), 0)
    assert.strictEqual(await redis.zCard(zset), 0)
  })
})

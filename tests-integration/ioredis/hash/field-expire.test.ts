import { test, describe, before, after } from 'node:test'
import assert from 'node:assert'
import { Cluster, Redis } from 'ioredis'
import { TestRunner } from '../../test-config'
import {
  connectToSlotOwner,
  errorWithMessage,
  randomKey,
  waitUntilGone,
} from '../../utils'

const testRunner = new TestRunner()

describe(`Hash Commands Integration (${testRunner.getBackendName()})`, () => {
  let redisClient: Cluster | undefined

  before(async () => {
    redisClient = await testRunner.setupIoredisCluster('hash-integration')
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('HEXPIRE family sets and lazily expires hash fields', async () => {
    const tag = `{hexpire:${randomKey()}}`
    const key = `${tag}:hash`
    let directClient: Redis | undefined

    try {
      assert.ok(redisClient)
      directClient = await connectToSlotOwner(redisClient, key)
      await directClient.hset(
        key,
        'keep',
        'value1',
        'soon',
        'value2',
        'zero',
        'value3',
        'past',
        'value4',
        'pxat',
        'value5',
      )

      assert.deepStrictEqual(
        await directClient.hexpire(key, '10', 'FIELDS', '2', 'keep', 'missing'),
        [1, -2],
      )
      assert.deepStrictEqual(
        await directClient.hpexpire(key, '0', 'FIELDS', '1', 'zero'),
        [2],
      )
      assert.deepStrictEqual(
        await directClient.hexpireat(key, '1', 'FIELDS', '1', 'past'),
        [2],
      )
      assert.deepStrictEqual(
        await directClient.hpexpireat(
          key,
          String(Date.now() + 10_000),
          'FIELDS',
          '1',
          'pxat',
        ),
        [1],
      )
      assert.deepStrictEqual(
        await directClient.hpexpire(key, '5', 'FIELDS', '1', 'soon'),
        [1],
      )

      await waitUntilGone(
        () => directClient!.hget(key, 'soon'),
        "hash field 'soon' (5ms TTL)",
        { timeoutMs: 1000 },
      )

      assert.strictEqual(await directClient.hget(key, 'soon'), null)
      assert.deepStrictEqual(
        await directClient.hmget(key, 'keep', 'soon', 'zero', 'past', 'pxat'),
        ['value1', null, null, null, 'value5'],
      )
      assert.strictEqual(await directClient.hexists(key, 'soon'), 0)
      assert.strictEqual(await directClient.hstrlen(key, 'soon'), 0)
      assert.strictEqual(await directClient.hlen(key), 2)
      assert.deepStrictEqual((await directClient.hkeys(key)).sort(), [
        'keep',
        'pxat',
      ])
      assert.deepStrictEqual((await directClient.hvals(key)).sort(), [
        'value1',
        'value5',
      ])
      assert.deepStrictEqual(await directClient.hgetall(key), {
        keep: 'value1',
        pxat: 'value5',
      })
    } finally {
      await directClient?.del(key)
      directClient?.disconnect()
    }
  })

  test('hexpiretime and hpexpiretime read the expiration back', async () => {
    const key = `{hexpiretime:${randomKey()}}:hash`
    const fields = ['timed', 'plain', 'missing']
    let directClient: Redis | undefined

    try {
      assert.ok(redisClient)
      directClient = await connectToSlotOwner(redisClient, key)
      await directClient.hset(key, { timed: '1', plain: '2' })
      await directClient.hexpireat(key, 9999999999, 'FIELDS', 1, 'timed')
      assert.deepStrictEqual(
        await directClient.hexpiretime(key, 'FIELDS', 3, ...fields),
        [9999999999, -1, -2],
      )
      assert.deepStrictEqual(
        await directClient.hpexpiretime(key, 'FIELDS', 3, ...fields),
        [9999999999000, -1, -2],
      )
    } finally {
      await directClient?.del(key)
      directClient?.disconnect()
    }
  })

  test('HSCAN omits expired hash fields', async () => {
    const key = `{hexpire-hscan:${randomKey()}}:hash`
    let directClient: Redis | undefined

    try {
      assert.ok(redisClient)
      directClient = await connectToSlotOwner(redisClient, key)
      await directClient.hset(key, 'keep', 'value1', 'gone', 'value2')

      assert.deepStrictEqual(
        await directClient.hpexpire(key, '5', 'FIELDS', '1', 'gone'),
        [1],
      )

      await waitUntilGone(
        () => directClient!.hget(key, 'gone'),
        "hash field 'gone' (5ms TTL)",
        { timeoutMs: 1000 },
      )

      const [, scanEntries] = (await directClient.hscan(key, '0')) as [
        string,
        string[],
      ]
      const scanned = new Map<string, string>()
      for (let i = 0; i < scanEntries.length; i += 2) {
        scanned.set(scanEntries[i], scanEntries[i + 1])
      }

      assert.deepStrictEqual(Object.fromEntries(scanned), { keep: 'value1' })
    } finally {
      await directClient?.del(key)
      directClient?.disconnect()
    }
  })

  test('HEXPIRE deletes the key when every field expires', async () => {
    const key = `{hexpire-empty:${randomKey()}}:hash`
    let directClient: Redis | undefined

    try {
      assert.ok(redisClient)
      directClient = await connectToSlotOwner(redisClient, key)
      await directClient.hset(key, 'field1', 'value1', 'field2', 'value2')

      assert.deepStrictEqual(
        await directClient.hpexpire(
          key,
          '0',
          'FIELDS',
          '2',
          'field1',
          'field2',
        ),
        [2, 2],
      )
      assert.strictEqual(await directClient.exists(key), 0)
      assert.strictEqual(await directClient.type(key), 'none')
    } finally {
      await directClient?.del(key)
      directClient?.disconnect()
    }
  })

  test('HEXPIRE condition flags match Redis', async () => {
    const key = `{hexpire-options:${randomKey()}}:hash`
    let directClient: Redis | undefined

    try {
      assert.ok(redisClient)
      directClient = await connectToSlotOwner(redisClient, key)
      await directClient.hset(
        key,
        'volatile',
        'value1',
        'nx',
        'value2',
        'xx',
        'value3',
        'lt',
        'value4',
      )

      assert.deepStrictEqual(
        await directClient.hexpire(key, '20', 'FIELDS', '1', 'volatile'),
        [1],
      )
      assert.deepStrictEqual(
        await directClient.hexpire(key, '30', 'NX', 'FIELDS', '1', 'volatile'),
        [0],
      )
      assert.deepStrictEqual(
        await directClient.hexpire(key, '30', 'NX', 'FIELDS', '1', 'nx'),
        [1],
      )
      assert.deepStrictEqual(
        await directClient.hexpire(key, '30', 'XX', 'FIELDS', '1', 'xx'),
        [0],
      )
      assert.deepStrictEqual(
        await directClient.hexpire(key, '30', 'XX', 'FIELDS', '1', 'volatile'),
        [1],
      )
      assert.deepStrictEqual(
        await directClient.hexpire(key, '10', 'GT', 'FIELDS', '1', 'nx'),
        [0],
      )
      assert.deepStrictEqual(
        await directClient.hexpire(key, '40', 'GT', 'FIELDS', '1', 'nx'),
        [1],
      )
      assert.deepStrictEqual(
        await directClient.hexpire(key, '10', 'LT', 'FIELDS', '1', 'lt'),
        [1],
      )
      assert.deepStrictEqual(
        await directClient.hexpire(key, '40', 'LT', 'FIELDS', '1', 'lt'),
        [0],
      )
    } finally {
      await directClient?.del(key)
      directClient?.disconnect()
    }
  })

  test('hash writes clear or preserve field TTLs like Redis', async () => {
    const key = `{hash-field-ttl-writes:${randomKey()}}:hash`
    let directClient: Redis | undefined

    try {
      assert.ok(redisClient)
      directClient = await connectToSlotOwner(redisClient, key)
      await directClient.hset(
        key,
        'replace',
        'old',
        'counter',
        '1',
        'float',
        '1.5',
      )
      assert.deepStrictEqual(
        await directClient.hpexpire(
          key,
          '500',
          'FIELDS',
          '3',
          'replace',
          'counter',
          'float',
        ),
        [1, 1, 1],
      )

      assert.strictEqual(await directClient.hset(key, 'replace', 'new'), 0)
      assert.strictEqual(await directClient.hincrby(key, 'counter', 1), 2)
      assert.strictEqual(
        await directClient.hincrbyfloat(key, 'float', 1),
        '2.5',
      )

      // Poll instead of sleeping past the TTL: HINCRBY kept 'counter' on its
      // original 500ms clock, and a fixed sleep has to out-wait both that and
      // the machine (#411).
      await waitUntilGone(
        () => directClient!.hget(key, 'counter'),
        "hash field 'counter' (500ms TTL, preserved by HINCRBY)",
      )

      assert.strictEqual(await directClient.hget(key, 'replace'), 'new')
      assert.strictEqual(await directClient.hget(key, 'counter'), null)
      assert.strictEqual(await directClient.hget(key, 'float'), null)
    } finally {
      await directClient?.del(key)
      directClient?.disconnect()
    }
  })

  test('HEXPIRE errors match Redis', async () => {
    const tag = `{hexpire-errors:${randomKey()}}`
    const hashKey = `${tag}:hash`
    const stringKey = `${tag}:string`
    let directClient: Redis | undefined

    try {
      assert.ok(redisClient)
      directClient = await connectToSlotOwner(redisClient, hashKey)
      await directClient.hset(hashKey, 'field', 'value')
      await directClient.set(stringKey, 'value')

      await assert.rejects(
        () => directClient?.hexpire(stringKey, '10', 'FIELDS', '1', 'field'),
        errorWithMessage(
          'WRONGTYPE Operation against a key holding the wrong kind of value',
        ),
      )
      await assert.rejects(
        () => directClient?.hexpire(stringKey, 'abc', 'FIELDS', '1', 'field'),
        errorWithMessage(
          'WRONGTYPE Operation against a key holding the wrong kind of value',
        ),
      )
      await assert.rejects(
        () => directClient?.hexpire(stringKey, '100', 'FIELDS', '5', 'field'),
        errorWithMessage(
          'WRONGTYPE Operation against a key holding the wrong kind of value',
        ),
      )
      await assert.rejects(
        () =>
          directClient?.call(
            'HEXPIRE',
            stringKey,
            '100',
            'FIELDS',
            '0',
            'field',
          ),
        errorWithMessage(
          'WRONGTYPE Operation against a key holding the wrong kind of value',
        ),
      )
      await assert.rejects(
        () => directClient?.call('HEXPIRE'),
        errorWithMessage("ERR wrong number of arguments for 'hexpire' command"),
      )
      await assert.rejects(
        () => directClient?.call('HEXPIRE', hashKey, '10'),
        errorWithMessage("ERR wrong number of arguments for 'hexpire' command"),
      )
      await assert.rejects(
        () => directClient?.hexpire(hashKey, 'abc', 'FIELDS', '1', 'field'),
        errorWithMessage('ERR value is not an integer or out of range'),
      )
      await assert.rejects(
        () => directClient?.hexpire(hashKey, '-1', 'FIELDS', '1', 'field'),
        errorWithMessage('ERR invalid expire time, must be >= 0'),
      )
      assert.strictEqual(await directClient.hget(hashKey, 'field'), 'value')
      await assert.rejects(
        () =>
          directClient?.hexpire(hashKey, '99999999999', 'FIELDS', '1', 'field'),
        errorWithMessage("ERR invalid expire time in 'hexpire' command"),
      )
      await assert.rejects(
        () =>
          directClient?.hexpireat(
            hashKey,
            '9999999999999999',
            'FIELDS',
            '1',
            'field',
          ),
        errorWithMessage("ERR invalid expire time in 'hexpireat' command"),
      )
      await assert.rejects(
        () =>
          directClient?.call(
            'HEXPIRE',
            hashKey,
            '9223372036854775807',
            'FIELDS',
            '1',
            'field',
          ),
        errorWithMessage("ERR invalid expire time in 'hexpire' command"),
      )
      await assert.rejects(
        () => directClient?.call('HEXPIRE', hashKey, '100', '1', 'field'),
        errorWithMessage("ERR wrong number of arguments for 'hexpire' command"),
      )
      await assert.rejects(
        () => directClient?.hexpire(hashKey, '10', 'FIELD', '1', 'field'),
        errorWithMessage(
          'ERR Mandatory argument FIELDS is missing or not at the right position',
        ),
      )
      await assert.rejects(
        () => directClient?.hexpire(hashKey, '100', '1', 'FIELDS', 'field'),
        errorWithMessage(
          'ERR Mandatory argument FIELDS is missing or not at the right position',
        ),
      )
      await assert.rejects(
        () => directClient?.hexpire(hashKey, '10', 'FIELDS', 'abc', 'field'),
        errorWithMessage('ERR Parameter `numFields` should be greater than 0'),
      )
      await assert.rejects(
        () => directClient?.hexpire(hashKey, '10', 'FIELDS', '0', 'field'),
        errorWithMessage('ERR Parameter `numFields` should be greater than 0'),
      )
      await assert.rejects(
        () => directClient?.hexpire(hashKey, '10', 'FIELDS', '2', 'field'),
        errorWithMessage(
          'ERR The `numfields` parameter must match the number of arguments',
        ),
      )
      await assert.rejects(
        () =>
          directClient?.hexpire(
            hashKey,
            '10',
            'NX',
            'XX',
            'FIELDS',
            '1',
            'field',
          ),
        errorWithMessage(
          'ERR Mandatory argument FIELDS is missing or not at the right position',
        ),
      )
      await assert.rejects(
        () =>
          directClient?.hexpire(
            hashKey,
            '10',
            'GT',
            'LT',
            'FIELDS',
            '1',
            'field',
          ),
        errorWithMessage(
          'ERR Mandatory argument FIELDS is missing or not at the right position',
        ),
      )
      await assert.rejects(
        () =>
          directClient?.hexpire(hashKey, '10', 'BOGUS', 'FIELDS', '1', 'field'),
        errorWithMessage(
          'ERR Mandatory argument FIELDS is missing or not at the right position',
        ),
      )
    } finally {
      await directClient?.del(hashKey, stringKey)
      directClient?.disconnect()
    }
  })
})

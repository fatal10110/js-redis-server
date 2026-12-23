import { after, before, describe, test } from 'node:test'
import assert from 'node:assert'
import { RedisClientType, RedisClusterType } from 'redis'
import { TestRunner } from '../../test-config'
import {
  assertBufferSetsEqual,
  bufferClient,
  connectToNodeRedisSlotOwner,
  errorWithMessage,
  randomKey,
} from '../../utils'

const testRunner = new TestRunner()

type ScanReply = [string, string[]]
type ScanBufferReply = [Buffer, Buffer[]]

describe(`Scan Commands Integration (node-redis, ${testRunner.getBackendName()})`, () => {
  let redisClient: RedisClusterType

  before(async () => {
    redisClient = (await testRunner.setupNodeRedisCluster()) as RedisClusterType
  })

  after(async () => {
    await testRunner.cleanup()
  })

  test('KEYS and top-level SCAN support MATCH and TYPE filters', async () => {
    const tag = `{scan-top:${randomKey()}}`
    const keys = [
      `${tag}:alpha`,
      `${tag}:beta`,
      `${tag}:user:1`,
      `${tag}:user:2`,
      `${tag}:hash`,
      `${tag}:set`,
      `${tag}:zset`,
    ]
    const directClient = await connectToNodeRedisSlotOwner(redisClient, keys[0])

    try {
      await directClient.set(keys[0], '1')
      await directClient.set(keys[1], '2')
      await directClient.set(keys[2], 'a')
      await directClient.set(keys[3], 'b')
      await directClient.hSet(keys[4], 'field', 'value')
      await directClient.sAdd(keys[5], 'member')
      await directClient.zAdd(keys[6], { score: 1, value: 'member' })

      assert.deepStrictEqual(
        stripTag(await directClient.keys(`${tag}:user:*`), tag),
        ['user:1', 'user:2'],
      )

      assert.deepStrictEqual(
        stripTag(
          await collectTopLevelScan(directClient, ['MATCH', `${tag}:user:*`]),
          tag,
        ),
        ['user:1', 'user:2'],
      )

      assert.deepStrictEqual(
        stripTag(
          await collectTopLevelScan(directClient, [
            'MATCH',
            `${tag}:*`,
            'TYPE',
            'hash',
          ]),
          tag,
        ),
        ['hash'],
      )

      assert.deepStrictEqual(
        await collectTopLevelScan(directClient, [
          'MATCH',
          `${tag}:*`,
          'TYPE',
          'nosuch',
        ]),
        [],
      )
    } finally {
      await directClient.del(keys)
      directClient.destroy()
    }
  })

  test('SCAN MATCH advances across non-matching COUNT batches', async () => {
    const tag = `{scan-sparse:${randomKey()}}`
    const keys: string[] = []
    const matchingKey = `${tag}:hit:only`
    const directClient = await connectToNodeRedisSlotOwner(
      redisClient,
      matchingKey,
    )

    try {
      for (let i = 0; i < 300; i++) {
        keys.push(`${tag}:miss:${i}`)
      }
      keys.push(matchingKey)

      await Promise.all(keys.map(key => directClient.set(key, '1')))

      const result = await collectTopLevelScanWithIterations(directClient, [
        'MATCH',
        `${tag}:hit:*`,
        'COUNT',
        '1',
      ])

      assert.deepStrictEqual(result.values, [matchingKey])
      assert.ok(result.iterations > result.values.length)
    } finally {
      await directClient.del(keys)
      directClient.destroy()
    }
  })

  test('SCAN MATCH handles interleaved matching and non-matching batches', async () => {
    const tag = `{scan-interleaved:${randomKey()}}`
    const names = [
      'hit:0',
      'hit:1',
      'miss:0',
      'miss:1',
      'hit:2',
      'miss:2',
      'hit:3',
      'hit:4',
      'miss:3',
      'hit:5',
    ]
    const keys = names.map(name => `${tag}:${name}`)
    const expected = keys.filter(key => key.includes(':hit:')).sort()
    const directClient = await connectToNodeRedisSlotOwner(redisClient, keys[0])

    try {
      await Promise.all(keys.map(key => directClient.set(key, '1')))

      const result = await collectTopLevelScanWithIterations(directClient, [
        'MATCH',
        `${tag}:hit:*`,
        'COUNT',
        '2',
      ])

      // A full cursor traversal must yield every matching key and nothing
      // else. `values` stays exact because MATCH filters.
      assert.deepStrictEqual(result.values, expected)

      // ...and it must actually have been a traversal. Without this, a backend
      // that ignored the cursor and returned everything in one round-trip
      // would pass. The bound is deliberately independent of the keyspace
      // size: the old `iterations > Math.ceil(expected.length / 2)` needed the
      // node to hold a known number of keys, which on a shared backend it
      // never does (#267, #395). `> 1` only needs SCAN to paginate at all.
      assert.ok(
        result.iterations > 1,
        `expected a multi-step traversal, got ${result.iterations} iteration(s)`,
      )
    } finally {
      await directClient.del(keys)
      directClient.destroy()
    }
  })

  test('SCAN TYPE advances across non-matching type COUNT batches', async () => {
    const tag = `{scan-type-sparse:${randomKey()}}`
    const keys: string[] = []
    const matchingKey = `${tag}:zset:only`
    const directClient = await connectToNodeRedisSlotOwner(
      redisClient,
      matchingKey,
    )

    try {
      const ops: Array<Promise<unknown>> = []
      for (let i = 0; i < 100; i++) {
        const stringKey = `${tag}:string:${i}`
        const hashKey = `${tag}:hash:${i}`
        const setKey = `${tag}:set:${i}`
        const listKey = `${tag}:list:${i}`

        keys.push(stringKey, hashKey, setKey, listKey)
        ops.push(directClient.set(stringKey, '1'))
        ops.push(directClient.hSet(hashKey, 'field', 'value'))
        ops.push(directClient.sAdd(setKey, 'member'))
        ops.push(directClient.rPush(listKey, 'member'))
      }

      keys.push(matchingKey)
      ops.push(directClient.zAdd(matchingKey, { score: 1, value: 'member' }))
      await Promise.all(ops)

      const result = await collectTopLevelScanWithIterations(directClient, [
        'MATCH',
        `${tag}:*`,
        'TYPE',
        'zset',
        'COUNT',
        '1',
      ])

      assert.deepStrictEqual(result.values, [matchingKey])
      assert.ok(result.iterations > result.values.length)
    } finally {
      await directClient.del(keys)
      directClient.destroy()
    }
  })

  test('KEYS matches Redis glob pattern semantics', async () => {
    const tag = `{scan-glob:${randomKey()}}`
    const names = ['a', 'a*', 'a/.', 'a/b', 'b', 'c', '{a,b}', '^', '-']
    const keys = names.map(name => `${tag}:${name}`)
    const directClient = await connectToNodeRedisSlotOwner(redisClient, keys[0])

    try {
      for (const key of keys) {
        await directClient.set(key, '1')
      }

      assert.deepStrictEqual(
        stripTag(await directClient.keys(`${tag}:a*`), tag),
        ['a', 'a*', 'a/.', 'a/b'],
      )
      assert.deepStrictEqual(
        stripTag(await directClient.keys(`${tag}:a\\*`), tag),
        ['a*'],
      )
      assert.deepStrictEqual(
        stripTag(await directClient.keys(`${tag}:[ab]`), tag),
        ['a', 'b'],
      )
      assert.deepStrictEqual(
        stripTag(await directClient.keys(`${tag}:[^a]`), tag),
        ['-', '^', 'b', 'c'],
      )
      assert.deepStrictEqual(
        stripTag(await directClient.keys(`${tag}:[!a]`), tag),
        ['a'],
      )
      assert.deepStrictEqual(
        stripTag(await directClient.keys(`${tag}:{a,b}`), tag),
        ['{a,b}'],
      )
      assert.deepStrictEqual(
        stripTag(await directClient.keys(`${tag}:[a\\-z]`), tag),
        ['-', 'a'],
      )
      assert.deepStrictEqual(
        stripTag(await directClient.keys(`${tag}:[a-]`), tag),
        ['^', 'a'],
      )
      assert.deepStrictEqual(
        stripTag(
          await collectTopLevelScan(directClient, ['MATCH', `${tag}:[a-]`]),
          tag,
        ),
        ['^', 'a'],
      )
    } finally {
      await directClient.del(keys)
      directClient.destroy()
    }
  })

  test('KEYS and top-level SCAN MATCH treat patterns as raw bytes', async () => {
    const tag = `{scan-raw:${randomKey()}}:`
    const prefix = Buffer.from(tag)
    const invalidUtf8Key = bufferKey(prefix, [0xff, 0xfe, 0x2f, 0x80])
    const utf8Key = Buffer.concat([prefix, Buffer.from('café', 'utf8')])
    const utf16LikeKey = Buffer.concat([prefix, Buffer.from('snow', 'utf16le')])
    const utf8LiteralStarKey = bufferKey(prefix, [0xe2, 0x82, 0xac, 0x2a])
    const directClient = await connectToNodeRedisSlotOwner(
      redisClient,
      invalidUtf8Key,
    )
    const buffered = bufferClient(directClient)

    try {
      await directClient.set(invalidUtf8Key, '1')
      await directClient.set(utf8Key, '1')
      await directClient.set(utf16LikeKey, '1')
      await directClient.set(utf8LiteralStarKey, '1')

      const invalidUtf8Keys = (await buffered.sendCommand([
        'KEYS',
        bufferKey(prefix, [0xff, 0x3f, 0x2a]),
      ])) as Buffer[]
      assertBufferSetsEqual(invalidUtf8Keys, [invalidUtf8Key])

      const singleByteCafeKeys = (await buffered.sendCommand([
        'KEYS',
        Buffer.concat([prefix, Buffer.from('caf?')]),
      ])) as Buffer[]
      assert.deepStrictEqual(singleByteCafeKeys, [])

      const twoByteCafeKeys = (await buffered.sendCommand([
        'KEYS',
        Buffer.concat([prefix, Buffer.from('caf??')]),
      ])) as Buffer[]
      assertBufferSetsEqual(twoByteCafeKeys, [utf8Key])

      assertBufferSetsEqual(
        await collectTopLevelScanBuffers(directClient, [
          'MATCH',
          bufferKey(prefix, [0x73, 0x00, 0x2a]),
        ]),
        [utf16LikeKey],
      )

      const literalStarKeys = (await buffered.sendCommand([
        'KEYS',
        bufferKey(prefix, [0xe2, 0x82, 0xac, 0x5c, 0x2a]),
      ])) as Buffer[]
      assertBufferSetsEqual(literalStarKeys, [utf8LiteralStarKey])
    } finally {
      await directClient.del([
        invalidUtf8Key,
        utf8Key,
        utf16LikeKey,
        utf8LiteralStarKey,
      ])
      directClient.destroy()
    }
  })

  test('scan MATCH treats patterns as raw bytes', async () => {
    const hashKey = taggedKey('raw-hash')
    const setKey = taggedKey('raw-set')
    const zsetKey = taggedKey('raw-zset')
    const rawHashField = Buffer.from([0x00, 0xff, 0xfe])
    const rawHashValue = Buffer.from([0x80, 0x81])
    const rawSetMember = Buffer.from([0x61, 0x00, 0x62])
    const rawZsetMember = Buffer.from('😀', 'utf16le')

    await redisClient.sendCommand(hashKey, false, [
      'HSET',
      hashKey,
      rawHashField,
      rawHashValue,
    ])
    await redisClient.sendCommand(setKey, false, ['SADD', setKey, rawSetMember])
    await redisClient.sendCommand(zsetKey, false, [
      'ZADD',
      zsetKey,
      '1',
      rawZsetMember,
    ])

    const hscan = (await bufferClient(redisClient).sendCommand(hashKey, true, [
      'HSCAN',
      hashKey,
      '0',
      'MATCH',
      Buffer.from([0x00, 0x3f, 0x3f]),
    ])) as ScanBufferReply
    assert.strictEqual(hscan[0].toString(), '0')
    assertBufferSetsEqual(hscan[1], [rawHashField, rawHashValue])

    const sscan = (await bufferClient(redisClient).sendCommand(setKey, true, [
      'SSCAN',
      setKey,
      '0',
      'MATCH',
      Buffer.from([0x61, 0x3f, 0x62]),
    ])) as ScanBufferReply
    assert.strictEqual(sscan[0].toString(), '0')
    assertBufferSetsEqual(sscan[1], [rawSetMember])

    const zscan = (await bufferClient(redisClient).sendCommand(zsetKey, true, [
      'ZSCAN',
      zsetKey,
      '0',
      'MATCH',
      Buffer.from([0x3d, 0xd8, 0x2a]),
    ])) as ScanBufferReply
    assert.strictEqual(zscan[0].toString(), '0')
    assertBufferSetsEqual(zscan[1], [rawZsetMember, Buffer.from('1')])
  })

  test('HSCAN NOVALUES returns only matching fields', async () => {
    const key = taggedKey('hscan-novalues')
    const directClient = await connectToNodeRedisSlotOwner(redisClient, key)

    try {
      await directClient.hSet(key, {
        'hit:1': 'v1',
        'hit:2': 'v2',
        miss: 'v3',
      })

      assert.deepStrictEqual(
        await collectHashScanNoValues(directClient, key, [
          'MATCH',
          'hit:*',
          'COUNT',
          '1',
          'NOVALUES',
          'novalues',
        ]),
        ['hit:1', 'hit:2'],
      )
    } finally {
      await directClient.del(key)
      directClient.destroy()
    }
  })

  test('scan COUNT errors match Redis', async () => {
    const key = taggedKey('errors')
    const setKey = taggedKey('errors-set')
    await redisClient.hSet(key, 'field', 'value')
    await redisClient.sAdd(setKey, 'member')

    await assert.rejects(
      () => redisClient.sendCommand(undefined, true, ['SCAN']),
      errorWithMessage("ERR wrong number of arguments for 'scan' command"),
    )
    await assert.rejects(
      () => redisClient.sendCommand(undefined, true, ['KEYS']),
      errorWithMessage("ERR wrong number of arguments for 'keys' command"),
    )
    // From a node: the cluster client only takes the cursors it gave out.
    const node = await connectToNodeRedisSlotOwner(redisClient, key)
    try {
      await assert.rejects(
        () => node.sendCommand(['SCAN', 'abc']),
        errorWithMessage('ERR invalid cursor'),
      )
      await assert.rejects(
        () => node.sendCommand(['SCAN', '-1', 'MATCH', 'missing']),
        errorWithMessage('ERR invalid cursor'),
      )
    } finally {
      node.destroy()
    }
    await assert.rejects(
      () => redisClient.sendCommand(undefined, true, ['SCAN', 'abc']),
      /^Error: SCAN: unknown cursor "abc"\./,
    )
    await assert.rejects(
      () =>
        redisClient.sendCommand(undefined, true, ['SCAN', '0', 'COUNT', 'abc']),
      errorWithMessage('ERR value is not an integer or out of range'),
    )
    await assert.rejects(
      () =>
        redisClient.sendCommand(undefined, true, ['SCAN', '0', 'COUNT', '0']),
      errorWithMessage('ERR syntax error'),
    )
    await assert.rejects(
      () =>
        redisClient.sendCommand(key, true, ['HSCAN', key, '0', 'COUNT', 'abc']),
      errorWithMessage('ERR value is not an integer or out of range'),
    )
    await assert.rejects(
      () =>
        redisClient.sendCommand(key, true, ['HSCAN', key, '0', 'COUNT', '0']),
      errorWithMessage('ERR syntax error'),
    )
    await assert.rejects(
      () => redisClient.sendCommand(undefined, true, ['SCAN', '0', 'NOVALUES']),
      errorWithMessage('ERR NOVALUES option can only be used in HSCAN'),
    )
    await assert.rejects(
      () =>
        redisClient.sendCommand(setKey, true, [
          'SSCAN',
          setKey,
          '0',
          'NOVALUES',
        ]),
      errorWithMessage('ERR NOVALUES option can only be used in HSCAN'),
    )
    await assert.rejects(
      () =>
        redisClient.sendCommand(key, true, [
          'HSCAN',
          key,
          '0',
          'NOVALUES',
          'EXTRA',
        ]),
      errorWithMessage('ERR syntax error'),
    )
  })
})

function taggedKey(name: string): string {
  return `{scan:${randomKey()}}:${name}`
}

function bufferKey(prefix: Buffer, bytes: number[]): Buffer {
  return Buffer.concat([prefix, Buffer.from(bytes)])
}

async function collectTopLevelScan(
  client: RedisClientType,
  options: Array<string | Buffer>,
): Promise<string[]> {
  const result = await collectTopLevelScanWithIterations(client, options)
  return result.values.sort()
}

/**
 * Iteration cap for a top-level SCAN loop. Top-level SCAN walks the node's
 * whole keyspace, not only the keys that match, and the real backend is never
 * flushed, so the page count grows with whatever other suites and earlier runs
 * left on that node (#453). A fixed cap would then fail for reasons unrelated
 * to the command under test. Scale it with DBSIZE instead: hash-table buckets
 * can outnumber keys and COUNT can be as low as 1, hence the generous factor.
 * The cap still catches a cursor that never returns to 0.
 */
async function topLevelScanCap(client: RedisClientType): Promise<number> {
  return 1000 + 16 * Number(await client.dbSize())
}

async function collectTopLevelScanWithIterations(
  client: RedisClientType,
  options: Array<string | Buffer>,
): Promise<{ values: string[]; iterations: number; pages: string[][] }> {
  const values: string[] = []
  const pages: string[][] = []
  let cursor = '0'
  let iterations = 0
  const cap = await topLevelScanCap(client)

  do {
    const [nextCursor, items] = (await client.sendCommand([
      'SCAN',
      cursor,
      ...options,
    ])) as ScanReply
    values.push(...items)
    pages.push(items)
    cursor = nextCursor
    iterations++
    assert.ok(iterations < cap)
  } while (cursor !== '0')

  return { values: values.sort(), iterations, pages }
}

async function collectTopLevelScanBuffers(
  client: RedisClientType,
  options: Array<string | Buffer>,
): Promise<Buffer[]> {
  const values: Buffer[] = []
  let cursor = Buffer.from('0')
  let iterations = 0
  const cap = await topLevelScanCap(client)

  do {
    const [nextCursor, items] = (await bufferClient(client).sendCommand([
      'SCAN',
      cursor,
      ...options,
    ])) as ScanBufferReply
    values.push(...items)
    cursor = nextCursor
    iterations++
    assert.ok(iterations < cap)
  } while (cursor.toString() !== '0')

  return values
}

async function collectHashScanNoValues(
  client: RedisClientType,
  key: string,
  options: Array<string | Buffer>,
): Promise<string[]> {
  const values: string[] = []
  let cursor = '0'
  let iterations = 0

  do {
    const [nextCursor, items] = (await client.sendCommand([
      'HSCAN',
      key,
      cursor,
      ...options,
    ])) as ScanReply
    values.push(...items)
    cursor = nextCursor
    iterations++
    assert.ok(iterations < 1000)
  } while (cursor !== '0')

  return values.sort()
}

function stripTag(keys: string[], tag: string): string[] {
  return keys.map(key => key.slice(tag.length + 1)).sort()
}

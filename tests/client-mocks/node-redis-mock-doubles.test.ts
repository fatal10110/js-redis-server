import { test, describe, afterEach } from 'node:test'
import assert from 'node:assert'
import {
  createNodeRedisMock,
  NODE_REDIS_DECODE_OPTIONS,
  type NodeRedisMockClient,
} from '../../src/client-mocks/node-redis-mock'
import { decodeRedisValue } from '../../src/core/decode-redis-value'
import { resolveCompatibilityProfile } from '../../src/core/compatibility/profile'

// #636: node-redis reads a RESP3 double digit by digit, which is often not the
// nearest number, and leaves a RESP2 one to exact parsing. Every value here was
// observed through real node-redis 6.0.0 against Redis 7.4.4 and 8.0.0
// (identical on both unless a test says otherwise).

const CATANIA = { longitude: '15.087269', latitude: '37.502669' }

describe('node-redis mock: doubles', () => {
  let client: NodeRedisMockClient | undefined

  afterEach(async () => {
    await client?.quit()
    client = undefined
  })

  async function makeClient(
    RESP: 2 | 3,
    compatibility: 'redis-7.4' | 'redis-8.0' = 'redis-8.0',
  ): Promise<NodeRedisMockClient> {
    client = (await createNodeRedisMock({
      RESP,
      compatibility,
    })) as NodeRedisMockClient
    return client
  }

  test('RESP3 scores lose the last digits, on every path', async () => {
    const c = await makeClient(3)
    await c.zAdd('z', { score: 0.30000000000000004, value: 'a' })
    const read = 0.3000000000000001
    assert.notStrictEqual(read, 0.30000000000000004)

    assert.strictEqual(await c.zScore('z', 'a'), read)
    assert.strictEqual(await c.zIncrBy('z', 0, 'a'), read)
    assert.strictEqual(await c.sendCommand(['ZSCORE', 'z', 'a']), read)
    assert.deepStrictEqual(await c.zRangeWithScores('z', 0, -1), [
      { value: 'a', score: read },
    ])
    assert.deepStrictEqual(
      await c.multi().zScore('z', 'a').zRangeWithScores('z', 0, -1).exec(),
      [read, [{ value: 'a', score: read }]],
    )
  })

  test('RESP2 scores stay exact', async () => {
    const c = await makeClient(2)
    const score = 0.30000000000000004
    await c.zAdd('z', { score, value: 'a' })
    assert.strictEqual(await c.zScore('z', 'a'), score)
    assert.strictEqual(await c.zIncrBy('z', 0, 'a'), score)
    assert.strictEqual(
      await c.sendCommand(['ZSCORE', 'z', 'a']),
      '0.30000000000000004',
    )
    assert.deepStrictEqual(await c.zRangeWithScores('z', 0, -1), [
      { value: 'a', score },
    ])
  })

  test('RESP3 scores at the edges of the double range', async () => {
    const c = await makeClient(3)
    const cases: [sent: number, read: number][] = [
      [-0.30000000000000004, -0.3000000000000001],
      [5e-324, 0],
      [1.7976931348623157e308, Infinity],
      [123456789012345680000, 123456789012345670000],
      [16451534676035586000, 16451534676035584000],
      [-230848090637657760, -230848090637657730],
      [236606479552035968, 236606479552036030],
      [0.1234567890123456, 0.1234567890123456],
      [1e-7, 1e-7],
      [3e300, 3e300],
      [-Infinity, -Infinity],
      [42, 42],
    ]
    for (const [sent, read] of cases) {
      await c.zAdd('z', { score: sent, value: 'm' })
      assert.strictEqual(await c.zScore('z', 'm'), read, String(sent))
    }
  })

  // Redis 8.0 sends `,15.087267458438873`, older ones `,15.08726745843887329`.
  for (const compatibility of ['redis-7.4', 'redis-8.0'] as const) {
    test(`RESP3 coordinates on ${compatibility}`, async () => {
      const c = await makeClient(3, compatibility)
      await c.geoAdd('g', { ...CATANIA, member: 'Catania' })
      const read = {
        longitude: 15.087267458438872,
        latitude: 37.50266842333161,
      }
      assert.deepStrictEqual(await c.geoPos('g', 'Catania'), [read])
      assert.deepStrictEqual(await c.sendCommand(['GEOPOS', 'g', 'Catania']), [
        [read.longitude, read.latitude],
      ])
      const found = await c.geoSearchWith(
        'g',
        'Catania',
        { radius: 1, unit: 'km' },
        ['WITHCOORD'],
      )
      assert.deepStrictEqual(found[0].coordinates, read)
    })
  }

  test('RESP2 coordinates are the text of the served version', async () => {
    const c = await makeClient(2, 'redis-7.4')
    await c.geoAdd('g', { ...CATANIA, member: 'Catania' })
    assert.deepStrictEqual(await c.geoPos('g', 'Catania'), [
      { longitude: '15.08726745843887329', latitude: '37.50266842333162032' },
    ])
  })

  test('the text of the served version is what gets read', () => {
    // From @redis/client's RESP/decoder.js, which reads a map key that is a
    // double the same way as a value.
    const value = { kind: 'double', value: 0.30000000000000004 } as const
    const options = {
      ...NODE_REDIS_DECODE_OPTIONS,
      version: 3,
      profile: resolveCompatibilityProfile('redis-7.0'),
    } as const
    assert.strictEqual(decodeRedisValue(value, options), 0.3000000000000001)
    assert.deepStrictEqual(
      decodeRedisValue({ kind: 'map', entries: [[value, value]] }, options),
      { '0.3000000000000001': 0.3000000000000001 },
    )
    assert.ok(
      Number.isNaN(decodeRedisValue({ kind: 'double', value: NaN }, options)),
    )
  })
})

import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'

/**
 * DUMP writes a hash or a set in the encoding it holds, which its history
 * decided, not the one its current content would get (#732). Checked against
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0,
 * 9.0.0. A real hashtable lists its members in random order, so every
 * hashtable here holds a single one.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const ziplists = profile === 'redis-6.2'
const listpackSets = !ziplists && profile !== 'redis-7.0'
const redisFieldTtl = profile === 'redis-7.4' || profile === 'redis-8.0'
const valkeyFieldTtl = profile === 'valkey-9.0'

const LONG = 'a'.repeat(65)
const DEADLINE = 4102444800 // 2100-01-01, in seconds
const DEADLINE_MS_HEX = '00d8c32cbb030000' // int64 LE

/** RDB_TYPE_HASH, one pair: `f` and the integer 1. */
const HASHTABLE_HASH = '04' + '01' + '0166' + 'c001'
/** The same pair as a ziplist (6.2) or a listpack. */
const PACKED_HASH = ziplists
  ? '0d' + '10' + '100000000d0000000200' + '000166' + '03f2' + 'ff'
  : '10' + '0c' + '0c0000000200' + '816602' + '0101' + 'ff'

describe(`DUMP writes the held encoding (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  async function send(...args: string[]): Promise<void> {
    conn.write(commandFrame(...args))
    const reply = (await conn.readRawFrame()).toString()
    assert.ok(!reply.startsWith('-'), `${args[0]}: ${reply}`)
  }

  /** DUMP's type byte and body, without the version and checksum footer. */
  async function dumpBody(key: string): Promise<string> {
    conn.write(commandFrame('DUMP', key))
    const payload = await conn.readFrame()
    assert.ok(Buffer.isBuffer(payload))
    return payload.subarray(0, -10).toString('hex')
  }

  /** Runs `body` with the config parameter `name` set to `value`. */
  async function withConfig(
    name: string,
    value: string,
    body: () => Promise<void>,
  ): Promise<void> {
    conn.write(commandFrame('CONFIG', 'GET', name))
    const previous = (await conn.readFrame()) as Buffer[]
    await send('CONFIG', 'SET', name, value)
    try {
      await body()
    } finally {
      await send('CONFIG', 'SET', name, previous[1].toString())
    }
  }

  test('a hash that shrank stays a hashtable', async () => {
    const key = `held:${randomKey()}`
    await send('HSET', key, 'f', LONG)
    await send('HSET', key, 'f', '1')
    assert.strictEqual(await dumpBody(key), HASHTABLE_HASH)
    await send('COPY', key, `${key}:copy`)
    assert.strictEqual(await dumpBody(`${key}:copy`), HASHTABLE_HASH)
  })

  test('a set that shrank stays a hashtable', async () => {
    const key = `held:${randomKey()}`
    await send('SADD', key, LONG, 'b')
    await send('SREM', key, LONG)
    assert.strictEqual(await dumpBody(key), '02' + '01' + '0162')
  })

  test('a packed hash outlives a lowered limit', async () => {
    const key = `held:${randomKey()}`
    await send('HSET', key, 'f', '1')
    const limit = ziplists
      ? 'hash-max-ziplist-value'
      : 'hash-max-listpack-value'
    await withConfig(limit, '0', async () => {
      assert.strictEqual(await dumpBody(key), PACKED_HASH)
    })
  })

  test(
    'a listpack set outlives a lowered limit',
    { skip: !listpackSets && 'no listpack sets before 7.2' },
    async () => {
      const key = `held:${randomKey()}`
      await send('SADD', key, 'a')
      await withConfig('set-max-listpack-value', '0', async () => {
        assert.strictEqual(
          await dumpBody(key),
          '14' + '0a' + '0a0000000100' + '816102' + 'ff',
        )
      })
    },
  )

  test('HINCRBY of a long field converts a hash from 7.0 only', async () => {
    const key = `held:${randomKey()}`
    await send('HSET', key, 'f', '1')
    await send('HINCRBY', key, LONG, '1')
    await send('HDEL', key, 'f')
    const type = (await dumpBody(key)).slice(0, 2)
    assert.strictEqual(type, ziplists ? '0d' : '04')
  })

  test(
    'field TTLs do not change a hashtable back',
    { skip: !redisFieldTtl && !valkeyFieldTtl && 'no hash field TTLs' },
    async () => {
      const key = `held:${randomKey()}`
      await send('HSET', key, 'f', LONG)
      await send('HSET', key, 'f', '1')
      await send('HEXPIREAT', key, `${DEADLINE}`, 'FIELDS', '1', 'f')
      assert.strictEqual(
        await dumpBody(key),
        redisFieldTtl
          ? // HASH_METADATA: the earliest deadline, then each field's offset.
            '18' + DEADLINE_MS_HEX + '01' + '01' + '0166' + 'c001'
          : '16' + '01' + '0166' + 'c001' + DEADLINE_MS_HEX,
      )
      await send('HPERSIST', key, 'FIELDS', '1', 'f')
      assert.strictEqual(await dumpBody(key), HASHTABLE_HASH)
    },
  )
})

import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'

import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'

/**
 * Redis 7.4+ turns a small hash into a `listpackex` as soon as a field TTL
 * command runs on it, and keeps its fields ordered by expiry: every whole-hash
 * read shows that order, and DUMP the encoding, even once the last TTL is gone
 * (#734). Valkey 9.0 keeps the insertion order. Checked against redis-server
 * 7.4.4, 8.0.0 and valkey-server 9.0.0.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const redis80 = profile === 'redis-8.0'
const listpackex = redis80 || profile === 'redis-7.4'
const fieldTtl = listpackex || profile === 'valkey-9.0'

const noFieldTtl = !fieldTtl && 'no hash field TTLs'
const noListpackex = !listpackex && 'no listpackex'
const noHsetex = !redis80 && 'no listpackex, or no HGETEX / HSETEX'

const DEADLINE = 4102444800000 // 2100-01-01, in milliseconds
const LATER = DEADLINE + 100_000

type Reply = Buffer | number | null | Reply[]

function text(reply: unknown): unknown {
  if (Buffer.isBuffer(reply)) return reply.toString()
  return Array.isArray(reply) ? reply.map(text) : reply
}

/**
 * The type and body DUMP writes for a listpackex (RDB_TYPE_HASH_LISTPACK_EX):
 * the registered deadline, then a listpack of field, value, deadline.
 */
function listpackexBody(
  minExpire: number,
  fields: [name: string, value: number, expiresAt?: number][],
): string {
  const int64 = (value: number) => {
    const bytes = Buffer.alloc(8)
    bytes.writeBigInt64LE(BigInt(value))
    return bytes.toString('hex')
  }
  const elements = fields
    .map(
      ([name, value, expiresAt]) =>
        `81${Buffer.from(name).toString('hex')}02` +
        `0${value}01` +
        (expiresAt === undefined ? '0001' : `f4${int64(expiresAt)}09`),
    )
    .join('')
  const header = Buffer.alloc(6)
  const size = 6 + elements.length / 2 + 1
  header.writeUInt32LE(size)
  header.writeUInt16LE(fields.length * 3, 4)
  const length = Buffer.from([size]).toString('hex')
  return `19${int64(minExpire)}${length}${header.toString('hex')}${elements}ff`
}

describe(`hash field TTL order (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  async function send(...args: (string | number)[]): Promise<unknown> {
    conn.write(commandFrame(...args.map(String)))
    return text(await conn.readFrame())
  }

  async function newHash(...fields: string[]): Promise<string> {
    const key = `{hto}:${randomKey()}`
    const pairs = fields.flatMap((field, i) => [field, `${i + 1}`])
    assert.strictEqual(await send('HSET', key, ...pairs), fields.length)
    return key
  }

  async function expireAt(
    key: string,
    deadline: number,
    ...fields: string[]
  ): Promise<void> {
    assert.deepStrictEqual(
      await send(
        'HPEXPIREAT',
        key,
        deadline,
        'FIELDS',
        fields.length,
        ...fields,
      ),
      fields.map(() => 1),
    )
  }

  async function expectOrder(key: string, fields: string): Promise<void> {
    assert.deepStrictEqual(await send('HKEYS', key), fields.split(' '))
  }

  async function dump(key: string): Promise<Buffer> {
    conn.write(commandFrame('DUMP', key))
    const payload = (await conn.readFrame()) as Reply
    assert.ok(Buffer.isBuffer(payload))
    return payload
  }

  /** DUMP's type byte and body, without the version and checksum footer. */
  async function expectDump(key: string, body: string): Promise<void> {
    const payload = await dump(key)
    assert.strictEqual(payload.subarray(0, -10).toString('hex'), body)
  }

  test(
    'whole-hash reads answer the soonest expiry first',
    { skip: noFieldTtl },
    async () => {
      const key = await newHash('a', 'b', 'c', 'd')
      await expireAt(key, LATER, 'c')
      await expireAt(key, DEADLINE, 'd')

      const keys = listpackex ? ['d', 'c', 'a', 'b'] : ['a', 'b', 'c', 'd']
      const values = listpackex ? ['4', '3', '1', '2'] : ['1', '2', '3', '4']
      const pairs = keys.flatMap((field, i) => [field, values[i]])
      assert.deepStrictEqual(await send('HKEYS', key), keys)
      assert.deepStrictEqual(await send('HVALS', key), values)
      assert.deepStrictEqual(await send('HGETALL', key), pairs)
      assert.deepStrictEqual(
        await send('EVAL', "return redis.call('HGETALL', KEYS[1])", 1, key),
        pairs,
      )
      if (!listpackex) return // the rest is in random order in a hashtable

      assert.deepStrictEqual(await send('HSCAN', key, 0), ['0', pairs])
      assert.deepStrictEqual(await send('HSCAN', key, 0, 'COUNT', 1), [
        '0',
        pairs,
      ])
      assert.deepStrictEqual(await send('HSCAN', key, 0, 'NOVALUES'), [
        '0',
        keys,
      ])
      assert.deepStrictEqual(await send('HRANDFIELD', key, 4), keys)
      assert.deepStrictEqual(
        await send('HRANDFIELD', key, 9, 'WITHVALUES'),
        pairs,
      )
    },
  )

  test(
    'a write that drops a TTL moves the field last',
    { skip: noListpackex },
    async () => {
      const key = await newHash('a', 'b', 'c', 'd')
      await expireAt(key, LATER, 'c')
      await expireAt(key, DEADLINE, 'd')

      await send('HPERSIST', key, 'FIELDS', 1, 'd')
      await expectOrder(key, 'c a b d')
      await send('HSET', key, 'c', 9)
      await expectOrder(key, 'a b d c')
      await send('HSETNX', key, 'e', 5)
      await expireAt(key, DEADLINE, 'b', 'e')
      await expectOrder(key, 'e b a d c')
      // Only b and e have a TTL to lose.
      await send('HSET', key, 'd', 1, 'b', 2, 'z', 3, 'e', 4)
      await expectOrder(key, 'a d c b z e')
    },
  )

  test(
    'a write that keeps the TTLs keeps the order',
    { skip: noListpackex },
    async () => {
      const key = await newHash('a', 'b', 'c')
      await expireAt(key, DEADLINE, 'c')
      await send('HINCRBY', key, 'c', 1)
      await send('HINCRBYFLOAT', key, 'c', '0.5')
      await send('HSET', key, 'a', 7)
      await send('HPERSIST', key, 'FIELDS', 1, 'a')
      await send('HPEXPIREAT', key, 1, 'XX', 'FIELDS', 1, 'a')
      await send('HPEXPIREAT', key, LATER, 'NX', 'FIELDS', 1, 'c')
      await expectOrder(key, 'c a b')
      assert.deepStrictEqual(
        await send('HPEXPIREAT', key, 1, 'FIELDS', 1, 'a'),
        [2],
      )
      await expectOrder(key, 'c b')
    },
  )

  test(
    'a field goes before the ones with the same deadline',
    { skip: noListpackex },
    async () => {
      const key = await newHash('a', 'b', 'c')
      await expireAt(key, DEADLINE, 'c', 'b')
      await expectOrder(key, 'b c a')
      await expireAt(key, DEADLINE, 'c')
      await expectOrder(key, 'c b a')
      await expireAt(key, LATER, 'a')
      await expectOrder(key, 'c b a')
    },
  )

  test(
    'setting the deadline a field already has is a write',
    { skip: noFieldTtl },
    async () => {
      const key = await newHash('a', 'b')
      await expireAt(key, DEADLINE, 'a')
      await send('WATCH', key)
      await expireAt(key, DEADLINE, 'a')
      await send('MULTI')
      await send('PING')
      assert.strictEqual(await send('EXEC'), null)

      await send('WATCH', key)
      await send('HPEXPIREAT', key, DEADLINE, 'NX', 'FIELDS', 1, 'a')
      await send('MULTI')
      await send('PING')
      assert.deepStrictEqual(await send('EXEC'), ['PONG'])
    },
  )

  test('COPY and RENAME keep the order', { skip: noListpackex }, async () => {
    const key = await newHash('a', 'b', 'c')
    await expireAt(key, DEADLINE, 'c')
    await expireAt(key, LATER, 'b')
    await send('COPY', key, `${key}:copy`)
    await expectOrder(`${key}:copy`, 'c b a')
    await send('RENAME', key, `${key}:renamed`)
    await expectOrder(`${key}:renamed`, 'c b a')
    await expireAt(`${key}:copy`, DEADLINE, 'a')
    await expectOrder(`${key}:copy`, 'a c b')
  })

  test('HGETEX and HSETEX order like HEXPIRE', { skip: noHsetex }, async () => {
    const key = await newHash('a', 'b', 'c')
    await send('HGETEX', key, 'PXAT', DEADLINE, 'FIELDS', 1, 'b')
    await expectOrder(key, 'b a c')
    await send('HGETEX', key, 'PERSIST', 'FIELDS', 2, 'a', 'b')
    await expectOrder(key, 'a c b')
    await send('HSETEX', key, 'PXAT', DEADLINE, 'FIELDS', 2, 'c', 7, 'z', 8)
    await expectOrder(key, 'z c a b')
    await send('HSETEX', key, 'KEEPTTL', 'FIELDS', 1, 'c', 6)
    await expectOrder(key, 'z c a b')
    await send('HSETEX', key, 'FIELDS', 1, 'c', 5)
    await expectOrder(key, 'z a b c')
  })

  test(
    'DUMP keeps the listpackex after the last TTL is gone',
    { skip: noListpackex },
    async () => {
      const persisted = await newHash('f', 'g', 'h')
      await expireAt(persisted, DEADLINE, 'g')
      await send('HPERSIST', persisted, 'FIELDS', 1, 'g')
      const body = listpackexBody(DEADLINE, [
        ['f', 1],
        ['h', 3],
        ['g', 2],
      ])
      await expectDump(persisted, body)
      await send('COPY', persisted, `${persisted}:copy`)
      await expectDump(`${persisted}:copy`, body)

      // HDEL of the last field with a TTL forgets the deadline.
      const deleted = await newHash('f', 'g')
      await expireAt(deleted, DEADLINE, 'f')
      await send('HDEL', deleted, 'f')
      await expectDump(deleted, listpackexBody(0, [['g', 2]]))
    },
  )

  test(
    'a field TTL command that sets none still makes a listpackex',
    { skip: noListpackex },
    async () => {
      const commands: (string | number)[][] = [
        ['HPEXPIREAT', DEADLINE, 'XX', 'FIELDS', 1, 'f'],
        ['HPEXPIREAT', DEADLINE, 'FIELDS', 1, 'missing'],
        ['HEXPIRE', 0, 'FIELDS', 1, 'gone'],
        ...(redis80
          ? [
              ['HGETEX', 'PERSIST', 'FIELDS', 1, 'f'],
              ['HGETEX', 'EX', 100, 'FIELDS', 1, 'missing'],
              ['HSETEX', 'PXAT', 1, 'FIELDS', 1, 'gone', 1],
            ]
          : []),
      ]
      for (const [name, ...args] of commands) {
        const key = await newHash('f', 'gone')
        await send(name, key, ...args)
        await send('HDEL', key, 'gone')
        await expectDump(key, listpackexBody(0, [['f', 1]]))
      }

      const plain = '100c0c0000000200816602' + '0101' + 'ff'
      for (const [name, ...args] of [
        ['HPERSIST', 'FIELDS', 1, 'f'],
        ['HTTL', 'FIELDS', 1, 'f'],
        ...(redis80
          ? [
              ['HGETEX', 'FIELDS', 1, 'f'],
              ['HSETEX', 'KEEPTTL', 'FIELDS', 1, 'f', 1],
              ['HSETEX', 'FNX', 'EX', 100, 'FIELDS', 1, 'f', 1],
            ]
          : []),
      ] as (string | number)[][]) {
        const key = await newHash('f')
        await send(name, key, ...args)
        await expectDump(key, plain)
      }
    },
  )

  test(
    'DUMP writes the deadline the server has registered',
    { skip: noListpackex },
    async () => {
      // HPERSIST and HDEL leave it alone while another field has a TTL, and so
      // does a later deadline.
      const key = await newHash('a', 'b', 'c')
      await expireAt(key, DEADLINE, 'a')
      await expireAt(key, LATER, 'b')
      await send('HDEL', key, 'a')
      await expectDump(
        key,
        listpackexBody(DEADLINE, [
          ['b', 2, LATER],
          ['c', 3],
        ]),
      )
      await expireAt(key, LATER + 100_000, 'c')
      await expectDump(
        key,
        listpackexBody(DEADLINE, [
          ['b', 2, LATER],
          ['c', 3, LATER + 100_000],
        ]),
      )

      // Replacing the earliest one moves it, unless by less than 4 seconds.
      const moved = await newHash('a')
      await expireAt(moved, DEADLINE, 'a')
      await expireAt(moved, DEADLINE + 3999, 'a')
      await expectDump(
        moved,
        listpackexBody(DEADLINE, [['a', 1, DEADLINE + 3999]]),
      )
      await expireAt(moved, DEADLINE - 1, 'a')
      await expectDump(
        moved,
        listpackexBody(DEADLINE, [['a', 1, DEADLINE - 1]]),
      )
      await expireAt(moved, DEADLINE + 4000, 'a')
      await expectDump(
        moved,
        listpackexBody(DEADLINE + 4000, [['a', 1, DEADLINE + 4000]]),
      )
    },
  )

  test(
    'RESTORE loads a listpackex and registers its earliest deadline',
    { skip: noListpackex },
    async () => {
      const key = await newHash('a', 'b')
      await expireAt(key, DEADLINE, 'a')
      await send('HPERSIST', key, 'FIELDS', 1, 'a')
      const restored = `${key}:restored`
      conn.write(commandFrame('RESTORE', restored, '0', await dump(key)))
      assert.strictEqual(text(await conn.readFrame()), 'OK')
      await expectDump(
        restored,
        listpackexBody(0, [
          ['b', 2],
          ['a', 1],
        ]),
      )
      await expireAt(restored, LATER, 'a')
      await expectOrder(restored, 'a b')
      await expectDump(
        restored,
        listpackexBody(LATER, [
          ['a', 1, LATER],
          ['b', 2],
        ]),
      )
    },
  )

  test(
    'RESTORE orders the fields of a small hashtable payload',
    { skip: noListpackex },
    async () => {
      // A field too long for a listpack makes a hashtable, which stays one.
      const long = 'x'.repeat(65)
      const key = await newHash('a', 'b', 'c', long)
      await send('HDEL', key, long)
      await expireAt(key, DEADLINE, 'c')
      await expireAt(key, LATER, 'b')
      const payload = await dump(key)
      assert.strictEqual(payload[0], 0x18) // RDB_TYPE_HASH_METADATA
      const restored = `${key}:restored`
      conn.write(commandFrame('RESTORE', restored, '0', payload))
      assert.strictEqual(text(await conn.readFrame()), 'OK')
      await expectOrder(restored, 'c b a')
      await expectDump(
        restored,
        listpackexBody(DEADLINE, [
          ['c', 3, DEADLINE],
          ['b', 2, LATER],
          ['a', 1],
        ]),
      )
    },
  )

  test(
    'expiring the earliest field registers the next deadline',
    { skip: noListpackex },
    async () => {
      const key = await newHash('a', 'b')
      await expireAt(key, DEADLINE, 'b')
      await send('HPEXPIRE', key, 50, 'FIELDS', 1, 'a')
      const expected = listpackexBody(DEADLINE, [['b', 2, DEADLINE]])
      // A real server expires fields in a periodic job.
      const giveUp = Date.now() + 5000
      let body = ''
      while (body !== expected && Date.now() < giveUp) {
        await new Promise(resolve => setTimeout(resolve, 25))
        body = (await dump(key)).subarray(0, -10).toString('hex')
      }
      assert.strictEqual(body, expected)
    },
  )
})

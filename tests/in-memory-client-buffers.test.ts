import { test, describe, afterEach } from 'node:test'
import assert from 'node:assert'
import { createInMemoryClient, createInMemoryRedis } from '../src'
import type { InMemoryRedisClient, RedisCommandArgument } from '../src'

// #709: a socket copies every byte, so a caller's Buffer and the keyspace never
// share memory. The socketless client has to make those copies itself.

type Command = [name: string, ...args: RedisCommandArgument[]]

/** Overwrite every Buffer in a reply, however deeply it is nested. */
function scribble(reply: unknown): number {
  if (Buffer.isBuffer(reply)) {
    reply.fill('X')
    return 1
  }
  if (reply === null || typeof reply !== 'object') {
    return 0
  }
  return Object.values(reply).reduce<number>(
    (count, item) => count + scribble(item),
    0,
  )
}

describe('in-memory client: argument Buffers are copied', () => {
  let client: InMemoryRedisClient

  afterEach(() => {
    client?.close()
  })

  const writers: {
    write: (buf: Buffer) => Command
    before?: Command
    read: Command
    expected: unknown
  }[] = [
    {
      write: buf => ['SET', 'k', buf],
      read: ['GET', 'k'],
      expected: 'original',
    },
    {
      write: buf => ['RPUSH', 'k', buf],
      read: ['LRANGE', 'k', 0, -1],
      expected: ['original'],
    },
    {
      write: buf => ['LPUSH', 'k', buf],
      read: ['LRANGE', 'k', 0, -1],
      expected: ['original'],
    },
    {
      before: ['RPUSH', 'k', 'old'],
      write: buf => ['LSET', 'k', 0, buf],
      read: ['LRANGE', 'k', 0, -1],
      expected: ['original'],
    },
    {
      before: ['RPUSH', 'k', 'pivot'],
      write: buf => ['LINSERT', 'k', 'BEFORE', 'pivot', buf],
      read: ['LRANGE', 'k', 0, -1],
      expected: ['original', 'pivot'],
    },
    {
      write: buf => ['SADD', 'k', buf],
      read: ['SMEMBERS', 'k'],
      expected: ['original'],
    },
    {
      write: buf => ['ZADD', 'k', 1, buf],
      read: ['ZRANGE', 'k', 0, -1],
      expected: ['original'],
    },
    {
      write: buf => ['HSET', 'k', 'f', buf],
      read: ['HGET', 'k', 'f'],
      expected: 'original',
    },
    {
      write: buf => ['XADD', 'k', '1-1', buf, buf],
      read: ['XRANGE', 'k', '-', '+'],
      expected: [['1-1', ['original', 'original']]],
    },
    {
      write: buf => ['SET', buf, 'v'],
      read: ['GET', 'original'],
      expected: 'v',
    },
  ]

  for (const { write, before, read, expected } of writers) {
    const label = write(Buffer.from('<buffer>')).join(' ')

    test(`${label}: a later mutation does not reach the store`, async () => {
      client = await createInMemoryClient()
      if (before) {
        await client.command(...before)
      }
      const buf = Buffer.from('original')
      await client.command(...write(buf))
      buf.fill('X')
      assert.deepStrictEqual(await client.command(...read), expected)
    })
  }

  test('a reused HSET field Buffer leaves a consistent hash', async () => {
    client = await createInMemoryClient()
    const field = Buffer.from('field-one')
    await client.command('HSET', 'h', field, 'v')
    field.fill('Y')
    assert.deepStrictEqual(await client.command('HGETALL', 'h'), [
      'field-one',
      'v',
    ])
    assert.strictEqual(await client.command('HEXISTS', 'h', 'field-one'), 1)
    assert.strictEqual(await client.command('HEXISTS', 'h', 'YYYYYYYYY'), 0)
  })

  test('arguments are taken when the command is called', async () => {
    client = await createInMemoryClient()
    const buf = Buffer.from('original')
    const pending = client.command('RPUSH', 'l', buf)
    buf.fill('X')
    await pending
    assert.deepStrictEqual(await client.command('LRANGE', 'l', 0, -1), [
      'original',
    ])
  })
})

describe('in-memory client: reply Buffers are copied', () => {
  let client: InMemoryRedisClient

  afterEach(() => {
    client?.close()
  })

  const seed: Command[] = [
    ['SET', 'str', 'value'],
    ['HSET', 'h', 'field', 'value'],
    ['RPUSH', 'l', 'value'],
    ['SADD', 's', 'value'],
    ['ZADD', 'z', 1, 'value'],
    ['XADD', 'x', '1-1', 'field', 'value'],
  ]

  const reads: Command[] = [
    ['GET', 'str'],
    ['HGET', 'h', 'field'],
    ['HGETALL', 'h'],
    ['HMGET', 'h', 'field'],
    ['HVALS', 'h'],
    ['HKEYS', 'h'],
    ['HSCAN', 'h', 0],
    ['HRANDFIELD', 'h'],
    ['HRANDFIELD', 'h', 1, 'WITHVALUES'],
    ['LRANGE', 'l', 0, -1],
    ['LINDEX', 'l', 0],
    ['SMEMBERS', 's'],
    ['SRANDMEMBER', 's'],
    ['ZRANGE', 'z', 0, -1, 'WITHSCORES'],
    ['XRANGE', 'x', '-', '+'],
    ['KEYS', '*'],
  ]

  for (const version of [2, 3]) {
    for (const read of reads) {
      test(`RESP${version} ${read.join(' ')}: mutating the reply changes nothing`, async () => {
        client = await createInMemoryClient({ returnBuffers: true })
        await client.command('HELLO', version)
        for (const command of seed) {
          await client.command(...command)
        }
        const snapshot = structuredClone(await client.command(...read))
        assert.ok(
          scribble(await client.command(...read)) > 0,
          'the reply holds a Buffer',
        )
        assert.deepStrictEqual(
          structuredClone(await client.command(...read)),
          snapshot,
        )
      })
    }
  }

  test('an element returned twice is two Buffers', async () => {
    client = await createInMemoryClient({ returnBuffers: true })
    await client.command('SADD', 's', 'value')
    const reply = await client.command('SRANDMEMBER', 's', -2)
    assert.ok(Array.isArray(reply))
    scribble(reply[0])
    assert.deepStrictEqual(reply[1], Buffer.from('value'))
  })

  test('subscribers share a message neither with the publisher nor with each other', async () => {
    const redis = await createInMemoryRedis()
    try {
      const subscribers = [
        redis.connect({ returnBuffers: true }),
        redis.connect({ returnBuffers: true }),
      ]
      for (const subscriber of subscribers) {
        await subscriber.command('SUBSCRIBE', 'ch')
      }
      const message = Buffer.from('original')
      await redis.connect().command('PUBLISH', 'ch', message)
      message.fill('X')

      for (const subscriber of subscribers) {
        for await (const frame of subscriber.pushes()) {
          assert.ok(Array.isArray(frame))
          assert.deepStrictEqual(frame[2], Buffer.from('original'))
          scribble(frame)
          break
        }
      }
    } finally {
      redis.close()
    }
  })
})

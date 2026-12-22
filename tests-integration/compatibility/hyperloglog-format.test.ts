import assert from 'node:assert'
import { createHash } from 'node:crypto'
import { after, before, describe, test } from 'node:test'

import { expectReply, send } from '../raw-tcp/helpers'
import { RawRedisConnection } from '../raw-tcp/raw-connection'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'

/**
 * The string a HyperLogLog is stored as (#664): `HYLL`, the encoding (0 dense,
 * 1 sparse), 3 unused bytes, the count PFCOUNT stored (stale while its top bit
 * is set), then the registers. Captured from redis-server 6.2.14, 7.0.15,
 * 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0, 9.0.0: the same on all of them,
 * but for a CONFIG SET error and VAL opcodes after the last register.
 */
const testRunner = new TestRunner()
const profile = activeProfile

const INVALID_HLL =
  '-WRONGTYPE Key is not a valid HyperLogLog string value.\r\n'
const CORRUPTED = '-INVALIDOBJ Corrupted HLL object detected\r\n'
const OK = '+OK\r\n'

/** A value written as latin1 text: `HYLL`, encoding, unused, count, registers. */
function hll(
  registers: string,
  { encoding = '\x01', unused = '\0\0\0', count = '\0'.repeat(8) } = {},
): Buffer {
  return Buffer.from(`HYLL${encoding}${unused}${count}${registers}`, 'latin1')
}

const STALE = { count: '\0'.repeat(7) + '\x80' }
const ABC = '`\xf3\x80P\xb1\x84K\xfb\x80BZ'
const EMPTY = '\x7f\xff'

function bulk(value: Buffer): Buffer {
  return Buffer.concat([
    Buffer.from(`$${value.length}\r\n`),
    value,
    Buffer.from('\r\n'),
  ])
}

describe(`HyperLogLog string format (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  const fresh = () => `hllfmt:${randomKey()}`

  async function reply(...args: (string | Buffer)[]): Promise<string> {
    conn.write(commandFrame(...args))
    return (await conn.readRawFrame()).toString()
  }

  async function get(key: string): Promise<Buffer> {
    conn.write(commandFrame('GET', key))
    const value = await conn.readFrame()
    assert.ok(Buffer.isBuffer(value))
    return value
  }

  /** Runs `body` with `hll-sparse-max-bytes` at `value`, then puts 3000 back. */
  async function withSparseMax(
    value: string,
    body: () => Promise<void>,
  ): Promise<void> {
    const set = (bytes: string) =>
      expectReply(conn, ['CONFIG', 'SET', 'hll-sparse-max-bytes', bytes], OK)
    await set(value)
    try {
      await body()
    } finally {
      await set('3000')
    }
  }

  test('PFADD writes a sparse value, PFCOUNT stores the count in it', async () => {
    const key = fresh()
    await expectReply(conn, ['PFADD', key, 'a', 'b', 'c'], ':1\r\n')
    await expectReply(conn, ['GET', key], bulk(hll(ABC, STALE)))
    await expectReply(conn, ['STRLEN', key], ':27\r\n')

    await expectReply(conn, ['PFCOUNT', key], ':3\r\n')
    const count = '\x03' + '\0'.repeat(7)
    await expectReply(conn, ['GET', key], bulk(hll(ABC, { count })))

    // Nothing new: the stored count stays valid.
    await expectReply(conn, ['PFADD', key, 'a'], ':0\r\n')
    await expectReply(conn, ['GET', key], bulk(hll(ABC, { count })))
    // A change marks it stale and keeps its other bytes.
    await expectReply(conn, ['PFADD', key, 'd'], ':1\r\n')
    await expectReply(
      conn,
      ['GET', key],
      bulk(
        hll('\\{\x80Dv\x80P\xb1\x84K\xfb\x80BZ', {
          count: '\x03' + '\0'.repeat(6) + '\x80',
        }),
      ),
    )
  })

  test('PFADD without elements and PFMERGE without sources make an empty one', async () => {
    const [added, merged] = [fresh(), fresh()]
    await expectReply(conn, ['PFADD', added], ':1\r\n')
    await expectReply(conn, ['GET', added], bulk(hll(EMPTY, STALE)))
    await expectReply(conn, ['PFCOUNT', added], ':0\r\n')
    await expectReply(conn, ['GET', added], bulk(hll(EMPTY)))
    await expectReply(conn, ['PFMERGE', merged], OK)
    await expectReply(conn, ['GET', merged], bulk(hll(EMPTY, STALE)))
  })

  test('the value is the same from EXEC and from a script', async () => {
    const [queued, scripted] = [fresh(), fresh()]
    await send(conn, ['MULTI'])
    await send(conn, ['PFADD', queued, 'x'])
    await send(conn, ['GET', queued])
    await expectReply(
      conn,
      ['EXEC'],
      Buffer.concat([
        Buffer.from('*2\r\n:1\r\n'),
        bulk(hll('\x7f\xf5\x84\x08', STALE)),
      ]),
    )
    const script =
      "return {redis.call('PFADD', KEYS[1], 'a'), redis.call('GET', KEYS[1])}"
    await expectReply(
      conn,
      ['EVAL', script, '1', scripted],
      Buffer.concat([
        Buffer.from('*2\r\n:1\r\n'),
        bulk(hll('q\xa6\x84NW', STALE)),
      ]),
    )
  })

  test('many elements: sparse up to 3000 bytes, then dense', async () => {
    // Elements so far, the PFCOUNT reply, STRLEN and the sha1 of GET.
    const rows = [
      [10, 10, 48, 'e3e04df1a81a6ff6'],
      [500, 502, 1050, '54c23f2d1a0d61f4'],
      [1500, 1500, 2722, 'e31c9dd1080de9d2'],
      [3000, 3002, 12304, 'a456ded68989065f'],
      [20000, 19986, 12304, '0aff780e7abbc86b'],
    ] as const
    const key = fresh()
    let added = 0
    for (const [upTo, count, length, digest] of rows) {
      const elements = Array.from(
        { length: upTo - added },
        (_, i) => `element:${added + i}`,
      )
      added = upTo
      await expectReply(conn, ['PFADD', key, ...elements], ':1\r\n')
      await expectReply(conn, ['PFCOUNT', key], `:${count}\r\n`)
      const value = await get(key)
      assert.strictEqual(value.length, length, `${upTo} elements`)
      assert.strictEqual(
        createHash('sha1').update(value).digest('hex').slice(0, 16),
        digest,
        `${upTo} elements`,
      )
    }

    // A dense input makes the destination dense, a sparse one included.
    const [sparse, created] = [fresh(), fresh()]
    await expectReply(conn, ['PFADD', sparse, 'a'], ':1\r\n')
    await expectReply(conn, ['PFMERGE', sparse, key], OK)
    await expectReply(conn, ['PFMERGE', created, sparse, key], OK)
    await expectReply(conn, ['STRLEN', sparse], ':12304\r\n')
    await expectReply(
      conn,
      ['GETRANGE', created, '0', '15'],
      bulk(hll('', { ...STALE, encoding: '\0' })),
    )
  })

  test('PFMERGE of sparse values stays sparse', async () => {
    const [source, empty, dest] = [fresh(), fresh(), fresh()]
    await send(conn, ['PFADD', source, 'a', 'b', 'c'])
    await send(conn, ['PFADD', empty])
    await expectReply(conn, ['PFMERGE', dest, source, empty], OK)
    await expectReply(conn, ['GET', dest], bulk(hll(ABC, STALE)))
    await expectReply(conn, ['PFCOUNT', dest, empty], ':3\r\n')
    // A PFCOUNT of several keys stores nothing.
    await expectReply(conn, ['GET', dest], bulk(hll(ABC, STALE)))
  })

  test('values written by SET are read', async () => {
    const key = fresh()
    await expectReply(conn, ['SET', key, hll(ABC, STALE)], OK)
    await expectReply(conn, ['PFCOUNT', key], ':3\r\n')
    await expectReply(conn, ['PFADD', key, 'a', 'b', 'c'], ':0\r\n')
    await expectReply(conn, ['PFADD', key, 'd'], ':1\r\n')
    await expectReply(conn, ['PFCOUNT', key], ':4\r\n')

    // A valid count is taken as it is; the unused bytes are kept.
    const unused = '\xff\xff\xff'
    const count = '\x05' + '\0'.repeat(7)
    await expectReply(conn, ['SET', key, hll(EMPTY, { unused, count })], OK)
    await expectReply(conn, ['PFCOUNT', key], ':5\r\n')
    await expectReply(conn, ['PFADD', key, 'a'], ':1\r\n')
    await expectReply(
      conn,
      ['GET', key],
      bulk(
        hll('q\xa6\x84NW', { unused, count: '\x05' + '\0'.repeat(6) + '\x80' }),
      ),
    )
  })

  test('the estimate of a dense value at its limits', async () => {
    const key = fresh()
    // Every register at one value: 4 of them take 3 bytes.
    const rows = [
      ['\xae\xeb\xba', ':831657068615270144\r\n'], // 46
      ['\x71\x1c\xc7', ':6653256548922161152\r\n'], // 49
      ['\xb2\x2c\xcb', ':-9223372036854775808\r\n'], // 50: past int64
      ['\xff\xff\xff', ':-9223372036854775808\r\n'], // 63
    ] as const
    for (const [four, count] of rows) {
      const value = hll(four.repeat(4096), { ...STALE, encoding: '\0' })
      await expectReply(conn, ['SET', key, value], OK)
      await expectReply(conn, ['PFCOUNT', key], count)
      await expectReply(conn, ['PFCOUNT', key, fresh()], count)
    }
  })

  test('strings that are no HyperLogLog are WRONGTYPE', async () => {
    const key = fresh()
    const values = [
      'foo',
      Buffer.alloc(16384),
      hll(EMPTY, { encoding: '\x02' }),
      hll('', { encoding: '\0' }),
      Buffer.from('HYLL\x01'),
      Buffer.from('hyll\x01' + '\0'.repeat(11) + '\x7f\x7f'),
    ]
    for (const value of values) {
      await expectReply(conn, ['SET', key, value], OK)
      await expectReply(conn, ['PFADD', key, 'a'], INVALID_HLL)
      await expectReply(conn, ['PFCOUNT', key], INVALID_HLL)
      await expectReply(conn, ['PFCOUNT', fresh(), key], INVALID_HLL)
      await expectReply(conn, ['PFMERGE', key], INVALID_HLL)
      await expectReply(conn, ['PFMERGE', fresh(), key], INVALID_HLL)
    }
  })

  test('sparse values that do not cover the registers are INVALIDOBJ', async () => {
    const key = fresh()
    // No opcode at all: only a valid count can be read.
    await expectReply(conn, ['SET', key, hll('')], OK)
    await expectReply(conn, ['PFCOUNT', key], ':0\r\n')
    await expectReply(conn, ['PFADD', key, 'a'], CORRUPTED)
    await expectReply(conn, ['PFMERGE', fresh(), key], CORRUPTED)
    await expectReply(conn, ['PFCOUNT', key, fresh()], CORRUPTED)

    // One register short: PFADD only fails on that one.
    await expectReply(conn, ['SET', key, hll('\x7f\xfe', STALE)], OK)
    await expectReply(conn, ['PFCOUNT', key], CORRUPTED)
    await expectReply(conn, ['PFADD', key, 'a'], ':1\r\n')
    await expectReply(conn, ['PFMERGE', key], CORRUPTED)

    // Half the registers: `d` is in 7292, `a` in 12711. PFADD keeps `d` as it
    // fails on `a`.
    await expectReply(conn, ['SET', key, hll('\x5f\xff')], OK)
    await expectReply(conn, ['PFADD', key, 'a'], CORRUPTED)
    await expectReply(conn, ['GET', key], bulk(hll('\x5f\xff')))
    await expectReply(conn, ['PFADD', key, 'd', 'a'], CORRUPTED)
    await expectReply(conn, ['GET', key], bulk(hll('\\{\x80C\x82', STALE)))
  })

  test('VAL opcodes after the last register', async () => {
    const [key, dest] = [fresh(), fresh()]
    await expectReply(conn, ['SET', key, hll(EMPTY + '\x80', STALE)], OK)
    await expectReply(conn, ['PFCOUNT', key], CORRUPTED)
    // Only a release with the overflow check refuses them when merging.
    const checked = profile === 'valkey-9.0'
    await expectReply(
      conn,
      ['PFCOUNT', key, fresh()],
      checked ? CORRUPTED : ':0\r\n',
    )
    await expectReply(conn, ['PFMERGE', dest, key], checked ? CORRUPTED : OK)
    await expectReply(
      conn,
      ['GET', dest],
      checked ? '$-1\r\n' : bulk(hll(EMPTY, STALE)),
    )
  })

  test('hll-sparse-max-bytes', async () => {
    const name = 'hll-sparse-max-bytes'
    await expectReply(
      conn,
      ['CONFIG', 'GET', name],
      `*2\r\n$20\r\n${name}\r\n$4\r\n3000\r\n`,
    )
    await withSparseMax('1k', async () => {
      await expectReply(
        conn,
        ['CONFIG', 'GET', name],
        `*2\r\n$20\r\n${name}\r\n$4\r\n1000\r\n`,
      )
    })
    for (const value of ['-1', 'abc']) {
      await expectReply(
        conn,
        ['CONFIG', 'SET', name, value],
        profile === 'redis-6.2'
          ? `-ERR Invalid argument '${value}' for CONFIG SET '${name}' - argument must be a memory value\r\n`
          : `-ERR CONFIG SET failed (possibly related to argument '${name}') - argument must be a memory value\r\n`,
      )
    }

    // A new value is sparse; the first one to outgrow the limit turns dense.
    await withSparseMax('0', async () => {
      const key = fresh()
      await expectReply(conn, ['PFADD', key], ':1\r\n')
      await expectReply(conn, ['STRLEN', key], ':18\r\n')
      await expectReply(conn, ['PFADD', key, 'a'], ':1\r\n')
      await expectReply(conn, ['STRLEN', key], ':12304\r\n')
    })
    await withSparseMax('21', async () => {
      const key = fresh()
      await expectReply(conn, ['PFADD', key, 'a'], ':1\r\n')
      await expectReply(conn, ['STRLEN', key], ':21\r\n')
      await expectReply(conn, ['PFADD', key, 'b'], ':1\r\n')
      await expectReply(conn, ['STRLEN', key], ':12304\r\n')
      assert.strictEqual(await reply('PFCOUNT', key), ':2\r\n')
    })
  })
})

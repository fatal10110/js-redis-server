import assert from 'node:assert/strict'
import { after, before, describe, test } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'

import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection, respText } from '../raw-tcp/raw-connection'
import { expectReply, send } from '../raw-tcp/helpers'

/**
 * What a SCAN-family iteration returns (#657, #685). Checked against
 * redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and valkey-server 8.0.0 /
 * 9.0.0.
 *
 * - A value in a compact encoding (intset, listpack, ziplist) is answered
 *   whole with cursor 0, whatever the cursor and COUNT. Only a hashtable or a
 *   skiplist is paged. A set of non-integers is a hashtable before 7.2.
 * - An element present for the whole iteration is always returned, whatever
 *   else is deleted or expires between two calls.
 *
 * The cursors and the order of a paged scan are undefined on a real server, so
 * paged scans are only checked for being paged and for what they return
 * overall. Nothing here uses CONFIG SET, so the file is safe on a shared
 * server.
 */
const testRunner = new TestRunner()
const profile = activeProfile
const legacy = profile === 'redis-6.2'
const listpackSets = profile !== 'redis-6.2' && profile !== 'redis-7.0'
const hashSizeHint = listpackSets
const fieldTtl = ['redis-7.4', 'redis-8.0', 'valkey-9.0'].includes(profile)

const LONG = 'a'.repeat(65)

function names(prefix: string, count: number): string[] {
  return Array.from({ length: count }, (_, i) => `${prefix}${i}`)
}

function whole(...items: string[]): string {
  const bulks = items.map(item => `$${item.length}\r\n${item}\r\n`)
  return `*2\r\n$1\r\n0\r\n*${items.length}\r\n${bulks.join('')}`
}

describe(`SCAN iteration (${testRunner.getBackendName()}, ${profile})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn?.close()
    await testRunner.cleanup()
  })

  /** One page: the next cursor and the names of the elements on it. */
  async function page(
    command: string[],
    cursor: string,
    options: string[],
  ): Promise<{ cursor: string; elements: string[] }> {
    conn.write(commandFrame(...command, cursor, ...options))
    const reply = (await conn.readFrame()) as [unknown, unknown[]]
    const items = reply[1].map(respText)
    const pairs = command[0] === 'HSCAN' || command[0] === 'ZSCAN'
    return {
      cursor: respText(reply[0]),
      elements: pairs ? items.filter((_, i) => i % 2 === 0) : items,
    }
  }

  /** A whole iteration, running `between` on every page before the next. */
  async function iterate(
    command: string[],
    options: string[],
    between: (elements: string[]) => Promise<void> = async () => {},
  ): Promise<{ seen: Set<string>; pages: number }> {
    const seen = new Set<string>()
    let cursor = '0'
    let pages = 0
    do {
      const next = await page(command, cursor, options)
      for (const element of next.elements) seen.add(element)
      cursor = next.cursor
      pages++
      await between(next.elements)
    } while (cursor !== '0')
    return { seen, pages }
  }

  async function add(
    scan: string,
    key: string,
    elements: string[],
  ): Promise<void> {
    if (scan === 'SSCAN') return send(conn, ['SADD', key, ...elements])
    if (scan === 'HSCAN') {
      return send(conn, ['HSET', key, ...elements.flatMap(e => [e, '1'])])
    }
    return send(conn, ['ZADD', key, ...elements.flatMap(e => ['1', e])])
  }

  const REMOVE: Record<string, string> = {
    HSCAN: 'HDEL',
    SSCAN: 'SREM',
    ZSCAN: 'ZREM',
  }

  /** Whether a collection of 100 elements or so is paged, or comes whole. */
  async function isPaged(scan: string, key: string): Promise<boolean> {
    const first = await page([scan, key], '0', ['COUNT', '1'])
    const { seen } = await iterate([scan, key], ['COUNT', '10'])
    if (first.cursor === '0') {
      assert.deepStrictEqual(new Set(first.elements), seen)
      return false
    }
    assert.ok(first.elements.length < seen.size)
    return true
  }

  describe('a compact value is answered whole with cursor 0', () => {
    for (const cursor of ['0', '7', '18446744073709551615']) {
      test(`from cursor ${cursor}`, async () => {
        const [zset, intset, hash] = [randomKey(), randomKey(), randomKey()]
        await send(conn, ['ZADD', zset, '2', 'b', '1', 'a'])
        await send(conn, ['SADD', intset, '3', '1', '2'])
        await send(conn, ['HSET', hash, 'f', '1', 'g', '2'])

        const one = [cursor, 'COUNT', '1']
        await expectReply(
          conn,
          ['ZSCAN', zset, ...one],
          whole('a', '1', 'b', '2'),
        )
        await expectReply(conn, ['SSCAN', intset, ...one], whole('1', '2', '3'))
        await expectReply(
          conn,
          ['HSCAN', hash, ...one],
          whole('f', '1', 'g', '2'),
        )
        await expectReply(
          conn,
          ['HSCAN', hash, ...one, 'MATCH', 'g'],
          whole('g', '2'),
        )
      })
    }

    test('up to the entry limits', async () => {
      const [zset, intset, hash] = [randomKey(), randomKey(), randomKey()]
      await add('ZSCAN', zset, names('m', 128))
      await add('SSCAN', intset, names('', 512))
      await add('HSCAN', hash, names('f', 512))
      assert.strictEqual(await isPaged('ZSCAN', zset), false)
      assert.strictEqual(await isPaged('SSCAN', intset), false)
      assert.strictEqual(await isPaged('HSCAN', hash), false)
    })

    test('a set of strings only from 7.2', async () => {
      const key = randomKey()
      await add('SSCAN', key, names('m', 128))
      assert.strictEqual(await isPaged('SSCAN', key), !listpackSets)
      if (!listpackSets) return

      const small = randomKey()
      await add('SSCAN', small, ['x', 'y', 'z'])
      await expectReply(
        conn,
        ['SSCAN', small, '7', 'COUNT', '1'],
        whole('x', 'y', 'z'),
      )
    })
  })

  describe('a hashtable or a skiplist is paged', () => {
    test('past the entry limits', async () => {
      const cases: [string, string[]][] = [
        ['ZSCAN', names('m', 129)],
        ['SSCAN', names('', 513)],
        ['SSCAN', names('m', 129)],
        ['HSCAN', names('f', 513)],
      ]
      for (const [scan, elements] of cases) {
        const key = randomKey()
        await add(scan, key, elements)
        assert.strictEqual(await isPaged(scan, key), true, scan)
        const { seen } = await iterate([scan, key], ['COUNT', '10'])
        assert.deepStrictEqual(seen, new Set(elements), scan)
      }
    })

    test('after a long element, and still once it is gone', async () => {
      for (const scan of ['HSCAN', 'SSCAN', 'ZSCAN']) {
        const key = randomKey()
        await add(scan, key, [...names('m', 100), LONG])
        assert.strictEqual(await isPaged(scan, key), true, scan)
        await send(conn, [REMOVE[scan], key, LONG])
        assert.strictEqual(await isPaged(scan, key), true, scan)

        const copy = `${key}:copy`
        await send(conn, ['COPY', key, copy])
        assert.strictEqual(await isPaged(scan, copy), true, `${scan} of a copy`)
      }
    })

    test('for a hash given a long value', async () => {
      const key = randomKey()
      await add('HSCAN', key, names('f', 100))
      await send(conn, ['HSET', key, 'f0', LONG])
      assert.strictEqual(await isPaged('HSCAN', key), true)
    })
  })

  describe('writes that decide the encoding', () => {
    test('HINCRBY and HINCRBYFLOAT of a long field convert from 7.0', async () => {
      for (const command of ['HINCRBY', 'HINCRBYFLOAT']) {
        const key = randomKey()
        await add('HSCAN', key, names('f', 100))
        await send(conn, [command, key, LONG, '1'])
        assert.strictEqual(await isPaged('HSCAN', key), !legacy, command)
      }
    })

    test('HSETNX with a long value converts when it writes, on 6.2 always', async () => {
      const key = randomKey()
      await add('HSCAN', key, names('f', 100))
      await expectReply(conn, ['HSETNX', key, 'f0', LONG], ':0\r\n')
      assert.strictEqual(await isPaged('HSCAN', key), legacy)
      await expectReply(conn, ['HSETNX', key, 'g', LONG], ':1\r\n')
      assert.strictEqual(await isPaged('HSCAN', key), true)
    })

    test('HSET of more than 512 pairs converts up front from 7.2', async () => {
      for (const command of ['HSET', 'HMSET']) {
        const key = randomKey()
        const fields = [...names('f', 100), ...Array(413).fill('f0')]
        await send(conn, [command, key, ...fields.flatMap(f => [f, '1'])])
        assert.strictEqual(await isPaged('HSCAN', key), hashSizeHint, command)
      }
    })

    test('SADD of more than 128 members converts up front', async () => {
      const key = randomKey()
      await add('SSCAN', key, [...names('m', 100), ...Array(29).fill('m0')])
      assert.strictEqual(await isPaged('SSCAN', key), true)
    })

    test('an intset gaining a string is a listpack only if it fits', async () => {
      const [small, large] = [randomKey(), randomKey()]
      await add('SSCAN', small, names('', 100))
      await add('SSCAN', small, ['x'])
      assert.strictEqual(await isPaged('SSCAN', small), !listpackSets)
      await add('SSCAN', large, names('', 128))
      await add('SSCAN', large, ['x'])
      assert.strictEqual(await isPaged('SSCAN', large), true)
    })

    test('SPOP of nearly all of a set rebuilds it as a listpack from 7.2', async () => {
      const key = randomKey()
      await add('SSCAN', key, names('m', 700))
      await send(conn, ['SPOP', key, '600'])
      assert.strictEqual(await isPaged('SSCAN', key), !listpackSets)

      // A pop leaving more than a fifth of what it takes keeps the hashtable.
      const kept = randomKey()
      await add('SSCAN', kept, names('m', 200))
      await send(conn, ['SPOP', kept, '100'])
      assert.strictEqual(await isPaged('SSCAN', kept), true)
    })

    test('the set STORE commands encode their result afresh', async () => {
      const [source, other] = [randomKey(), randomKey()].map(k => `{s}${k}`)
      const target = `${source}:to`
      await add('SSCAN', source, [...names('m', 100), LONG])
      await add('SSCAN', other, [LONG])
      await send(conn, ['SDIFFSTORE', target, source, other])
      assert.strictEqual(await isPaged('SSCAN', target), !listpackSets)

      const short = `${source}:short`
      await add('SSCAN', short, names('m', 100))
      await send(conn, ['SINTERSTORE', target, source, short])
      assert.strictEqual(await isPaged('SSCAN', target), !listpackSets)

      for (const command of ['SINTERSTORE', 'SUNIONSTORE']) {
        await send(conn, [command, target, source])
        assert.strictEqual(await isPaged('SSCAN', target), true, command)
      }
    })

    test('DUMP and RESTORE keep a value compact or paged', async () => {
      const cases: [string, string[], boolean][] = [
        ['HSCAN', names('f', 100), false],
        ['HSCAN', names('f', 600), true],
        ['HSCAN', [...names('f', 100), LONG], true],
        ['SSCAN', names('', 100), false],
        ['SSCAN', names('', 600), true],
        ['SSCAN', names('m', 100), !listpackSets],
        ['SSCAN', [...names('m', 100), LONG], true],
      ]
      for (const [scan, elements, paged] of cases) {
        const key = randomKey()
        await add(scan, key, elements)
        conn.write(commandFrame('DUMP', key))
        const payload = (await conn.readFrame()) as Buffer
        const restored = `${key}:restored`
        conn.write(commandFrame('RESTORE', restored, '0', Buffer.from(payload)))
        assert.strictEqual((await conn.readRawFrame()).toString(), '+OK\r\n')
        assert.strictEqual(
          await isPaged(scan, restored),
          paged,
          `${scan} of ${elements.length}`,
        )
      }
    })

    test(
      'a field TTL makes a hash a hashtable on Valkey 9 only',
      { skip: !fieldTtl },
      async () => {
        const key = randomKey()
        await add('HSCAN', key, names('f', 100))
        // Nothing set, or a time already past: no conversion.
        await send(conn, ['HEXPIRE', key, '100', 'XX', 'FIELDS', '1', 'f0'])
        await send(conn, ['HEXPIRE', key, '100', 'FIELDS', '1', 'nope'])
        await send(conn, ['HEXPIRE', key, '0', 'FIELDS', '1', 'f1'])
        assert.strictEqual(await isPaged('HSCAN', key), false)

        const valkey = profile === 'valkey-9.0'
        await send(conn, ['HEXPIRE', key, '100', 'FIELDS', '1', 'f0'])
        assert.strictEqual(await isPaged('HSCAN', key), valkey)
        await send(conn, ['HPERSIST', key, 'FIELDS', '1', 'f0'])
        assert.strictEqual(await isPaged('HSCAN', key), valkey)
        if (profile === 'redis-7.4') return

        const ex = ['EX', '100', 'FIELDS', '1', 'f0']
        const got = randomKey()
        await add('HSCAN', got, names('f', 100))
        await send(conn, ['HGETEX', got, ...ex])
        assert.strictEqual(await isPaged('HSCAN', got), valkey)

        const set = randomKey()
        await add('HSCAN', set, names('f', 100))
        await send(conn, ['HSETEX', set, ...ex, 'v'])
        assert.strictEqual(await isPaged('HSCAN', set), valkey)
      },
    )
  })

  describe('elements present for the whole iteration are returned', () => {
    for (const scan of ['HSCAN', 'SSCAN', 'ZSCAN']) {
      test(`${scan} while each batch is deleted`, async () => {
        const key = randomKey()
        const elements = names('m', 1000)
        await add(scan, key, elements)
        const { seen, pages } = await iterate(
          [scan, key],
          ['COUNT', '100'],
          async batch => {
            if (batch.length === 0) return
            await send(conn, [REMOVE[scan], key, ...batch])
          },
        )
        assert.ok(pages > 1)
        assert.deepStrictEqual(seen, new Set(elements))
        await expectReply(conn, ['EXISTS', key], ':0\r\n')
      })

      test(`${scan} while others are deleted and added`, async () => {
        const key = randomKey()
        const stable = names('stable', 500)
        const others = names('other', 500)
        await add(scan, key, [...others, ...stable])
        let round = 0
        const { seen } = await iterate(
          [scan, key],
          ['COUNT', '50'],
          async () => {
            const gone = others.splice(0, 100)
            if (gone.length === 0) return
            await send(conn, [REMOVE[scan], key, ...gone])
            await add(scan, key, names(`new${round++}:`, 20))
          },
        )
        for (const element of stable) assert.ok(seen.has(element), element)
      })
    }

    test('SCAN while each batch is deleted', async () => {
      const prefix = `${randomKey()}:`
      const keys = names(prefix, 1000)
      await send(conn, ['MSET', ...keys.flatMap(key => [key, '1'])])
      const { seen } = await iterate(
        ['SCAN'],
        ['COUNT', '100', 'MATCH', `${prefix}*`],
        async batch => {
          if (batch.length > 0) await send(conn, ['DEL', ...batch])
        },
      )
      assert.deepStrictEqual(seen, new Set(keys))
      await expectReply(conn, ['EXISTS', ...keys], ':0\r\n')
    })

    test('SCAN while other keys expire', async () => {
      const prefix = `${randomKey()}:`
      const expiring = names(`${prefix}x`, 50)
      const stable = names(`${prefix}s`, 100)
      // Created first: an index-based cursor skips one stable key for each.
      await send(conn, ['MSET', ...expiring.flatMap(key => [key, '1'])])
      await send(conn, ['MSET', ...stable.flatMap(key => [key, '1'])])
      let expired = false
      const { seen } = await iterate(
        ['SCAN'],
        ['COUNT', '20', 'MATCH', `${prefix}*`],
        async batch => {
          // Wait for a page with some of these keys: others may come first.
          if (expired || batch.length === 0) return
          expired = true
          for (const key of expiring) await send(conn, ['PEXPIRE', key, '5'])
          await delay(30)
          await expectReply(conn, ['EXISTS', ...expiring], ':0\r\n')
        },
      )
      for (const key of stable) assert.ok(seen.has(key), key)
      await send(conn, ['DEL', ...stable])
    })

    test('HSCAN while other fields expire', { skip: !fieldTtl }, async () => {
      const key = randomKey()
      const expiring = names('x', 300)
      const stable = names('s', 400)
      await add('HSCAN', key, [...expiring, ...stable])
      let expired = false
      const { seen, pages } = await iterate(
        ['HSCAN', key],
        ['COUNT', '20'],
        async () => {
          if (expired) return
          expired = true
          await send(conn, [
            'HPEXPIRE',
            key,
            '5',
            'FIELDS',
            String(expiring.length),
            ...expiring,
          ])
          await delay(30)
        },
      )
      assert.ok(pages > 1)
      for (const field of stable) assert.ok(seen.has(field), field)
    })
  })
})

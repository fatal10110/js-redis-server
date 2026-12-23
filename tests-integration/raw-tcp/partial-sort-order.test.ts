import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply, send } from './helpers'

/**
 * The order of tied elements when only part of a result is returned (#745).
 *
 * GEO COUNT n (without ANY) below the number of matches, and SORT BY with a
 * LIMIT that leaves elements out, sort with pqsort(), which is not stable
 * beyond six elements. Everything else keeps ties in their original order.
 *
 * Every order below was read from redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4,
 * 8.0.0 and valkey-server 8.0.0, 9.0.0, which all agree.
 */
const testRunner = new TestRunner()

function bulks(values: string): string {
  const items = values.split(' ')
  const frames = items.map(item => `$${item.length}\r\n${item}\r\n`)
  return `*${items.length}\r\n${frames.join('')}`
}

const TEN = 'a b c d e f g h i j'
const TEN_REVERSED = 'j i h g f e d c b a'
const SIXTY = Array.from({ length: 60 }, (_, i) => String(i).padStart(2, '0'))

describe(`Raw TCP partial sort order (${testRunner.getBackendName()})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function addPoints(members: string): Promise<string> {
    const key = randomKey('partial-geo')
    const points = members.split(' ').flatMap(member => ['13', '38', member])
    await send(conn, ['GEOADD', key, ...points])
    return key
  }

  async function pushList(members: string): Promise<string> {
    const key = randomKey('partial-list')
    await send(conn, ['RPUSH', key, ...members.split(' ')])
    return key
  }

  describe('GEO COUNT', () => {
    const near = ['FROMLONLAT', '13', '38', 'BYRADIUS', '1', 'km']

    test('GEOSEARCH: members at one distance', async () => {
      const key = await addPoints(TEN)
      for (const [options, expected] of [
        ['COUNT 3', 'j b c'],
        ['COUNT 3 ASC', 'j b c'],
        ['COUNT 3 DESC', 'j b c'],
        ['COUNT 9', 'j b c d e f g h i'],
        // Every match returned, or the first ones found: ties keep their order.
        ['COUNT 10', TEN],
        ['COUNT 10 DESC', TEN],
        ['COUNT 11', TEN],
        ['ASC', TEN],
        ['COUNT 3 ANY', 'a b c'],
        ['COUNT 3 ANY DESC', 'a b c'],
      ]) {
        await expectReply(
          conn,
          ['GEOSEARCH', key, ...near, ...options.split(' ')],
          bulks(expected),
        )
      }
    })

    test('up to six matches keep their order', async () => {
      const six = await addPoints('a b c d e f')
      await expectReply(
        conn,
        ['GEOSEARCH', six, ...near, 'COUNT', '3'],
        bulks('a b c'),
      )
      const eight = await addPoints('a b c d e f g h')
      await expectReply(
        conn,
        ['GEOSEARCH', eight, ...near, 'COUNT', '3'],
        bulks('h b c'),
      )
    })

    test('GEORADIUS, GEORADIUS_RO and GEORADIUSBYMEMBER', async () => {
      const key = await addPoints(TEN)
      for (const args of [
        ['GEORADIUS', key, '13', '38', '1', 'km'],
        ['GEORADIUS_RO', key, '13', '38', '1', 'km'],
        ['GEORADIUSBYMEMBER', key, 'a', '1', 'km'],
      ]) {
        await expectReply(conn, [...args, 'COUNT', '3'], bulks('j b c'))
      }
    })

    test('the STORE forms store the members the reply would hold', async () => {
      const key = await addPoints(TEN)
      const byStore = randomKey('partial-geo-stored')
      await expectReply(
        conn,
        ['GEOSEARCHSTORE', byStore, key, ...near, 'COUNT', '3'],
        ':3\r\n',
      )
      await expectReply(conn, ['ZRANGE', byStore, '0', '-1'], bulks('b c j'))

      const byRadius = randomKey('partial-geo-stored')
      const radius = ['GEORADIUS', key, '13', '38', '1', 'km', 'COUNT', '3']
      await expectReply(conn, [...radius, 'STOREDIST', byRadius], ':3\r\n')
      await expectReply(conn, ['ZRANGE', byRadius, '0', '-1'], bulks('b c j'))
    })

    test('sixty members at four distances', async () => {
      const key = randomKey('partial-geo-sixty')
      const points = SIXTY.flatMap((member, i) => [
        (13 + ((i * 7) % 4) * 0.01).toFixed(2),
        '38',
        member,
      ])
      await send(conn, ['GEOADD', key, ...points])
      for (const [options, expected] of [
        ['ASC COUNT 1', '04'],
        ['DESC COUNT 1', '05'],
        ['ASC COUNT 10', '04 12 16 20 24 28 00 32 36 40'],
        ['DESC COUNT 10', '05 57 53 49 45 41 37 33 29 25'],
        [
          'ASC COUNT 30',
          '04 12 16 20 24 28 00 32 36 40 44 48 52 56 08 59 03 07 11 15 19 23 27 31 35 39 43 47 51 55',
        ],
        [
          'DESC COUNT 30',
          '05 57 53 49 45 41 37 33 29 25 21 17 13 09 01 30 02 06 10 14 18 22 26 34 38 42 46 50 54 58',
        ],
      ]) {
        const search = `FROMLONLAT 13 38 BYRADIUS 10 km ${options}`
        await expectReply(
          conn,
          ['GEOSEARCH', key, ...search.split(' ')],
          bulks(expected),
        )
      }
    })
  })

  describe('SORT BY ... ALPHA LIMIT', () => {
    async function expectTiedOrder(key: string, by: string): Promise<void> {
      const sort = ['SORT', key, 'BY', by, 'ALPHA']
      for (const [options, expected] of [
        ['LIMIT 0 3', 'a i h'],
        ['LIMIT 0 3 DESC', 'a i h'],
        ['LIMIT -5 3', 'a i h'],
        ['LIMIT 2 3', 'h g f'],
        ['LIMIT 9 100', 'j'],
        ['LIMIT 1 -1', 'i h g f e d c b j'],
        // The whole list: ties keep their order.
        ['LIMIT 0 10', TEN_REVERSED],
        ['LIMIT 0 -1', TEN_REVERSED],
        ['ASC', TEN_REVERSED],
        ['DESC', TEN_REVERSED],
      ]) {
        await expectReply(
          conn,
          [...sort, ...options.split(' ')],
          bulks(expected),
        )
      }
      await expectReply(conn, [...sort, 'LIMIT', '0', '0'], '*0\r\n')
      await expectReply(conn, [...sort, 'LIMIT', '10', '3'], '*0\r\n')
    }

    test('missing weights', async () => {
      const key = await pushList(TEN_REVERSED)
      await expectTiedOrder(key, `${randomKey('partial-missing')}_*`)
    })

    test('equal weights', async () => {
      const key = await pushList(TEN_REVERSED)
      const weight = randomKey('partial-equal')
      for (const member of TEN.split(' ')) {
        await send(conn, ['SET', `${weight}_${member}`, '1'])
      }
      await expectTiedOrder(key, `${weight}_*`)
    })

    test('STORE and SORT_RO', async () => {
      const key = await pushList(TEN_REVERSED)
      const by = `${randomKey('partial-missing')}_*`
      const options = ['BY', by, 'ALPHA', 'LIMIT', '0', '3']
      const stored = randomKey('partial-list-stored')
      await expectReply(
        conn,
        ['SORT', key, ...options, 'STORE', stored],
        ':3\r\n',
      )
      await expectReply(conn, ['LRANGE', stored, '0', '-1'], bulks('a i h'))
      if (activeProfile === 'redis-6.2') return
      await expectReply(conn, ['SORT_RO', key, ...options], bulks('a i h'))
    })

    test('elements that never tie', async () => {
      const key = await pushList(TEN_REVERSED)
      const by = `${randomKey('partial-missing')}_*`
      const limit = ['LIMIT', '0', '3']
      // Equal numeric scores compare the elements themselves.
      await expectReply(conn, ['SORT', key, 'BY', by, ...limit], bulks('a b c'))
      await expectReply(conn, ['SORT', key, 'ALPHA', ...limit], bulks('a b c'))
    })

    test('sixty elements with five weights', async () => {
      const key = await pushList(SIXTY.join(' '))
      const weight = randomKey('partial-weight')
      for (const [i, member] of SIXTY.entries()) {
        await send(conn, ['SET', `${weight}_${member}`, `v${(i * 7) % 5}`])
      }
      for (const [options, expected] of [
        ['ASC LIMIT 0 10', '30 35 50 15 05 55 20 40 00 45'],
        ['DESC LIMIT 0 10', '27 22 17 52 57 47 42 07 37 02'],
        ['ASC LIMIT 25 10', '56 26 51 41 06 11 01 36 21 31'],
        ['DESC LIMIT 25 10', '26 51 46 56 41 06 31 16 11 21'],
        ['ASC LIMIT 50 10', '32 27 52 22 02 17 12 57 42 37'],
        ['DESC LIMIT 50 10', '50 15 10 00 25 30 40 45 55 20'],
      ]) {
        await expectReply(
          conn,
          ['SORT', key, 'BY', `${weight}_*`, 'ALPHA', ...options.split(' ')],
          bulks(expected),
        )
      }
    })
  })
})

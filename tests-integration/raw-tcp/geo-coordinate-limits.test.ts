import assert from 'node:assert'
import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, commandFrame, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * GEO positions at the coordinate limits, and what a search finds (#707).
 *
 * A decoded position is clamped to the limits. A search scans up to nine
 * geohash cells around the center, one after the other: the cells set the
 * order of an unsorted reply, and a center at longitude 180 never reaches the
 * cells on the other side of the antimeridian. Distances are computed with the
 * C library's sin / cos / asin, whose last digit STOREDIST stores.
 *
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0. Redis 8.0 prints coordinates with fewer digits.
 */
const testRunner = new TestRunner()
const isRedis80 = activeProfile === 'redis-8.0'

function bulk(value: string): string {
  return `$${Buffer.byteLength(value)}\r\n${value}\r\n`
}

function bulks(...values: string[]): string {
  return `*${values.length}\r\n${values.map(bulk).join('')}`
}

describe(`Raw TCP GEO coordinate limits (${testRunner.getBackendName()})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function geoadd(...points: string[]): Promise<string> {
    const key = randomKey('geo-limits')
    await expectReply(
      conn,
      ['GEOADD', key, ...points],
      `:${points.length / 3}\r\n`,
    )
    return key
  }

  function search(key: string, args: string): string[] {
    return ['GEOSEARCH', key, ...args.split(' ')]
  }

  test('a decoded position is clamped', async () => {
    const key = await geoadd('180', '0', 'a', '179', '0', 'b')
    await expectReply(
      conn,
      ['GEOPOS', key, 'a'],
      `*1\r\n${bulks('180', isRedis80 ? '1.2673605809254695e-6' : '0.00000126736058093')}`,
    )
    await expectReply(conn, ['GEODIST', key, 'a', 'b'], bulk('111226.2934'))
    // 111.2 km away, but its score is past the last cell's range.
    await expectReply(
      conn,
      search(key, 'FROMMEMBER b BYRADIUS 112 km'),
      bulks('b'),
    )

    const pole = await geoadd('180', '85.05112878', 'n')
    await expectReply(
      conn,
      ['GEOPOS', pole, 'n'],
      `*1\r\n${bulks('180', isRedis80 ? '85.05112878' : '85.0511287799999991')}`,
    )
  })

  test('a center at longitude 180 stays on its side', async () => {
    const key = await geoadd('-179.9', '0', 'west', '179.9', '0', 'east')
    const both = `*2\r\n${bulks('east', '11.1227')}${bulks('west', '11.1227')}`

    await expectReply(
      conn,
      search(key, 'FROMLONLAT 180 0 BYRADIUS 100 km ASC WITHDIST'),
      `*1\r\n${bulks('east', '11.1227')}`,
    )
    await expectReply(
      conn,
      search(key, 'FROMLONLAT 180 0 BYBOX 200 200 km'),
      bulks('east'),
    )
    await expectReply(
      conn,
      ['GEORADIUS', key, '180', '0', '100', 'km'],
      bulks('east'),
    )
    await expectReply(
      conn,
      search(key, 'FROMLONLAT -180 0 BYRADIUS 100 km ASC WITHDIST'),
      both,
    )
    await expectReply(
      conn,
      search(key, 'FROMLONLAT 179.95 0 BYRADIUS 100 km ASC'),
      bulks('east', 'west'),
    )
  })

  test('an unsorted search answers cell by cell', async () => {
    const key = await geoadd(
      ...'1 1 ne 1.1 1.1 ne2 -1 1 nw 1 -1 se -1 -1 sw'.split(' '),
      ...'3 0.5 e 0.5 3 n 0.5 -3 s -3 0.5 w'.split(' '),
    )
    const order = ['ne', 'ne2', 'e', 'n', 's', 'se', 'w', 'nw', 'sw']
    for (const by of ['BYRADIUS 400 km', 'BYBOX 800 800 km']) {
      await expectReply(
        conn,
        search(key, `FROMLONLAT 0.1 0.1 ${by}`),
        bulks(...order),
      )
    }
    await expectReply(
      conn,
      search(key, 'FROMLONLAT 0.1 0.1 BYRADIUS 400 km COUNT 3 ANY'),
      bulks('ne', 'ne2', 'e'),
    )
    // Past half the globe, neighbor cells wrap onto each other: no repeats.
    await expectReply(
      conn,
      ['GEORADIUS', key, '0.1', '0.1', '20000', 'km'],
      bulks(...order),
    )
  })

  test('members at the same distance keep their order under DESC', async () => {
    const key = await geoadd(...'13 38 b 13 38 a 13.0001 38 c'.split(' '))
    const near = 'FROMLONLAT 13 38 BYRADIUS 1 km'
    await expectReply(conn, search(key, `${near} ASC`), bulks('a', 'b', 'c'))
    await expectReply(conn, search(key, `${near} DESC`), bulks('c', 'a', 'b'))
    await expectReply(
      conn,
      search(key, `${near} DESC COUNT 2`),
      bulks('c', 'a'),
    )
  })

  test('STOREDIST stores the exact distance', async () => {
    const rows: [lon: string, lat: string, distance: string][] = [
      ['13.261566', '37.776145', '33.86938061044154'],
      ['12.637913', '38.108907', '33.94729834956988'],
      ['13.425334', '37.8338', '41.64882938424984'],
      ['2.877234', '50.424434', '1596.9768196428213'],
      ['28.97605', '69.725249', '3654.4964662735983'],
    ]
    const key = await geoadd(
      ...rows.flatMap(([lon, lat, distance]) => [lon, lat, distance]),
    )
    const stored = randomKey('geo-limits-dist')
    await expectReply(
      conn,
      [
        'GEOSEARCHSTORE',
        stored,
        key,
        ...'FROMLONLAT 13 38 BYRADIUS 5000 km STOREDIST'.split(' '),
      ],
      ':5\r\n',
    )
    for (const [, , distance] of rows) {
      const score = await scoreOf(stored, distance)
      assert.strictEqual(score, Number(distance))
    }
  })

  // Redis 6.2 / 7.0 print a score with 17 digits: compare the double.
  async function scoreOf(key: string, member: string): Promise<number> {
    conn.write(commandFrame('ZSCORE', key, member))
    const [, score] = (await conn.readRawFrame()).toString().split('\r\n')
    return Number(score)
  }
})

import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply } from './helpers'

/**
 * GEO reads of a sorted set whose scores are not geohashes (#687): fractions,
 * negative numbers, infinities and numbers past 2^52, such as the distances a
 * STOREDIST wrote.
 *
 * Real decodeGeohash() casts the score to uint64_t and decodes 32 bits per
 * axis, then clamps the position to the coordinate limits. A search selects
 * members by score range first, so a negative score is never found.
 *
 * Checked against redis-server 6.2.14, 7.0.15, 7.2.4, 7.4.4, 8.0.0 and
 * valkey-server 8.0.0, 9.0.0. Redis 8.0 prints coordinates with fewer digits.
 */
const testRunner = new TestRunner()
const isRedis80 = activeProfile === 'redis-8.0'

const NORTH = isRedis80 ? '85.05112878' : '85.0511287799999991'
const SOUTH = isRedis80 ? '-85.05112751263943' : '-85.05112751263942528'
const WEST = isRedis80 ? '-179.99999731779099' : '-179.99999731779098511'
const FIRST_NORTH = isRedis80 ? '-85.05112497791825' : '-85.05112497791824921'

function bulk(value: string): string {
  return `$${Buffer.byteLength(value)}\r\n${value}\r\n`
}

function bulks(...values: string[]): string {
  return `*${values.length}\r\n${values.map(bulk).join('')}`
}

describe(`Raw TCP GEO reads of odd scores (${testRunner.getBackendName()})`, () => {
  let conn: RawRedisConnection

  before(async () => {
    const port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  async function zadd(...pairs: string[]): Promise<string> {
    const key = randomKey('geo-odd')
    await expectReply(conn, ['ZADD', key, ...pairs], `:${pairs.length / 2}\r\n`)
    return key
  }

  test('GEOPOS and GEOHASH decode any score', async () => {
    const rows: [score: string, lon: string, lat: string, hash: string][] = [
      ['1.5', WEST, FIRST_NORTH, '00bh0hbj210'],
      ['-5', '180', NORTH, 'bp05b5048p0'],
      ['inf', WEST, SOUTH, '00bh0hbj200'],
      ['1e300', WEST, SOUTH, '00bh0hbj200'],
      ['-inf', '180', SOUTH, '00bh0hbj200'],
    ]
    for (const [score, lon, lat, hash] of rows) {
      const key = await zadd(score, 'm')
      await expectReply(conn, ['GEOPOS', key, 'm'], `*1\r\n${bulks(lon, lat)}`)
      await expectReply(conn, ['GEOHASH', key, 'm'], bulks(hash))
    }

    const past52Bits = await zadd('4503599627370496', 'm')
    await expectReply(
      conn,
      ['GEOPOS', past52Bits, 'm'],
      `*1\r\n${bulks(WEST, NORTH)}`,
    )
  })

  test('GEODIST and searches over fractional scores', async () => {
    const key = await zadd('1.5', 'm', '2', 'n')
    await expectReply(conn, ['GEODIST', key, 'm', 'n'], bulk('0.2866'))

    const near = ['FROMMEMBER', 'm', 'BYBOX', '100', '100', 'km', 'ASC']
    await expectReply(
      conn,
      ['GEOSEARCH', key, ...near, 'WITHDIST'],
      `*2\r\n${bulks('m', '0.0000')}${bulks('n', '0.0003')}`,
    )
    await expectReply(
      conn,
      ['GEOSEARCH', key, ...near, 'WITHHASH'],
      `*2\r\n*2\r\n${bulk('m')}:1\r\n*2\r\n${bulk('n')}:2\r\n`,
    )
    await expectReply(
      conn,
      ['GEORADIUSBYMEMBER', key, 'n', '100', 'km', 'ASC'],
      bulks('n', 'm'),
    )

    // The stored score keeps its fraction.
    const stored = randomKey('geo-odd-stored')
    await expectReply(conn, ['GEOSEARCHSTORE', stored, key, ...near], ':2\r\n')
    await expectReply(conn, ['ZSCORE', stored, 'm'], bulk('1.5'))
  })

  test('GEODIST between infinities', async () => {
    const key = await zadd('inf', 'p', '-inf', 'q')
    await expectReply(conn, ['GEODIST', key, 'p', 'q'], bulk('0.0257'))
  })

  test('a search never finds a negative score', async () => {
    const key = await zadd('-5', 'a', '-1.5', 'b', '3', 'c')
    await expectReply(
      conn,
      ['GEOSEARCH', key, 'FROMLONLAT', '180', '85.05', 'BYRADIUS', '100', 'km'],
      '*0\r\n',
    )
    await expectReply(
      conn,
      [
        'GEOSEARCH',
        key,
        'FROMLONLAT',
        '-180',
        '-85.05',
        'BYRADIUS',
        '100',
        'km',
      ],
      bulks('c'),
    )
    await expectReply(
      conn,
      ['GEORADIUSBYMEMBER', key, 'a', '100', 'km'],
      '*0\r\n',
    )
    await expectReply(
      conn,
      ['GEOSEARCH', key, 'FROMMEMBER', 'c', 'BYRADIUS', '20000', 'km'],
      bulks('c'),
    )
  })

  test('a STOREDIST destination can be read by GEO commands', async () => {
    const key = randomKey('geo-odd-src')
    const dist = randomKey('geo-odd-dist')
    await expectReply(
      conn,
      ['GEOADD', key, '13.361389', '38.115556', 'a', '15.087269', '37.5', 'b'],
      ':2\r\n',
    )
    await expectReply(
      conn,
      ['GEORADIUSBYMEMBER', key, 'a', '200', 'km', 'STOREDIST', dist],
      ':2\r\n',
    )
    await expectReply(conn, ['GEOHASH', dist, 'a'], bulks('00bh0hbj200'))
  })

  test('inside MULTI and EVAL', async () => {
    const key = await zadd('1.5', 'm')
    const position = `*1\r\n${bulks(WEST, FIRST_NORTH)}`
    await expectReply(conn, ['MULTI'], '+OK\r\n')
    await expectReply(conn, ['GEOPOS', key, 'm'], '+QUEUED\r\n')
    await expectReply(conn, ['EXEC'], `*1\r\n${position}`)
    await expectReply(
      conn,
      ['EVAL', "return redis.pcall('GEOPOS', KEYS[1], ARGV[1])", '1', key, 'm'],
      position,
    )
  })
})

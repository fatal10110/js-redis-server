import { after, before, describe, test } from 'node:test'
import { TestRunner } from '../test-config'
import { activeProfile, randomKey } from '../utils'
import { RawRedisConnection } from './raw-connection'
import { expectReply, send } from './helpers'

/**
 * GEOSEARCH / GEOSEARCHSTORE BYPOLYGON, new in Valkey 9.0 (#646). A point is
 * inside by the even-odd rule on plain longitude / latitude, which takes the
 * left and bottom edges and leaves out the right and top ones. Distances are
 * measured from the centroid of the vertices, in meters. Everywhere else the
 * token is a syntax error.
 *
 * Checked against valkey-server 9.0.0; the other side against redis-server
 * 8.0.0 and valkey-server 8.0.0.
 */
const testRunner = new TestRunner()
const supported = activeProfile === 'valkey-9.0'

const SYNTAX = '-ERR syntax error\r\n'
const VERTICES = '-ERR GEOSEARCH BYPOLYGON must have at least 3 vertices\r\n'
const VERTEX_COUNT = '-ERR invalid number of vertices\r\n'

// Palermo only, and both cities.
const WEST = 'BYPOLYGON 4 12 37 15 37 15 39 12 39'
const BOTH = 'BYPOLYGON 4 12 36 17 36 17 40 12 40'

// Palermo's position as stored.
const LON = '13.36138933897018433'
const LAT = '38.11555639549629859'

function bulk(value: string): string {
  return `$${Buffer.byteLength(value)}\r\n${value}\r\n`
}

function bulks(...values: string[]): string {
  return `*${values.length}\r\n${values.map(bulk).join('')}`
}

function withDist(...rows: [member: string, distance: string][]): string {
  return `*${rows.length}\r\n${rows.map(row => bulks(...row)).join('')}`
}

describe(`Raw TCP GEOSEARCH BYPOLYGON (${testRunner.getBackendName()}, ${activeProfile})`, () => {
  let conn: RawRedisConnection
  let port: number
  let tag: string
  let key: string
  let world: string

  const search = (args: string, expected: string, source = key) =>
    expectReply(conn, ['GEOSEARCH', source, ...args.split(' ')], expected)

  before(async () => {
    port = await testRunner.setupRawStandalone()
    conn = await RawRedisConnection.connect('127.0.0.1', port)
    tag = `{${randomKey('geo-polygon')}}`
    key = `${tag}:cities`
    world = `${tag}:world`
    await expectReply(
      conn,
      `GEOADD ${key} 13.361389 38.115556 Palermo 15.087269 37.502669 Catania`.split(
        ' ',
      ),
      ':2\r\n',
    )
    await expectReply(
      conn,
      `GEOADD ${world} 179.9 0 E -179.9 0 W 0 0 Z 100 60 F 45 45 M -45 -45 S`.split(
        ' ',
      ),
      ':6\r\n',
    )
  })

  after(async () => {
    conn.close()
    await testRunner.cleanup()
  })

  describe('before Valkey 9.0', { skip: supported }, () => {
    test('BYPOLYGON is a syntax error', async () => {
      await search(WEST, SYNTAX)
      await search('BYPOLYGON 2 12 37 15 37', SYNTAX)
      await search('BYPOLYGON x 12 37 15 37', SYNTAX)
      await search(WEST, SYNTAX, `${tag}:missing`)
      await expectReply(
        conn,
        ['GEOSEARCHSTORE', `${tag}:dest`, key, ...WEST.split(' ')],
        SYNTAX,
      )
    })

    test('the missing BY error does not name BYPOLYGON', async () => {
      await search(
        'FROMLONLAT 1 1 ASC WITHDIST',
        '-ERR exactly one of BYRADIUS and BYBOX can be specified for GEOSEARCH\r\n',
      )
    })
  })

  describe('from Valkey 9.0', { skip: !supported }, () => {
    test('finds the members inside, with every option', async () => {
      await search(WEST, bulks('Palermo'))
      await search(BOTH, bulks('Palermo', 'Catania'))
      await search(
        `${WEST} WITHDIST WITHCOORD WITHHASH`,
        `*1\r\n*4\r\n${bulk('Palermo')}${bulk('16924.0472')}:3479099956230698\r\n${bulks(LON, LAT)}`,
      )
      await search(
        `WITHDIST ${BOTH.toLowerCase()}`,
        withDist(['Palermo', '100190.1992'], ['Catania', '77850.3036']),
      )
      await search(WEST, '*0\r\n', `${tag}:missing`)
    })

    test('orders and counts by the distance from the centroid', async () => {
      await search(`${BOTH} ASC`, bulks('Catania', 'Palermo'))
      await search(`${BOTH} DESC`, bulks('Palermo', 'Catania'))
      await search(`${BOTH} COUNT 1`, bulks('Catania'))
      await search(`${BOTH} COUNT 1 DESC`, bulks('Palermo'))
      await search(`${BOTH} COUNT 1 ANY`, bulks('Palermo'))
    })

    test('the last of several BYPOLYGON wins', async () => {
      await search(
        `${BOTH} WITHDIST ${WEST}`,
        withDist(['Palermo', '16924.0472']),
      )
    })

    test('a point on an edge or a corner', async () => {
      const inside = bulks('Palermo')
      const outside = '*0\r\n'
      const rows: [polygon: string, expected: string][] = [
        // Left, right, bottom, top.
        [`4 ${LON} 37 14 37 14 39 ${LON} 39`, inside],
        [`4 12 37 ${LON} 37 ${LON} 39 12 39`, outside],
        [`4 12 ${LAT} 14 ${LAT} 14 39 12 39`, inside],
        [`4 12 37 14 37 14 ${LAT} 12 ${LAT}`, outside],
        // Bottom left, bottom right, top right, top left.
        [`4 ${LON} ${LAT} 14 ${LAT} 14 39 ${LON} 39`, inside],
        [`4 12 ${LAT} ${LON} ${LAT} ${LON} 39 12 39`, outside],
        [`4 12 37 ${LON} 37 ${LON} ${LAT} 12 ${LAT}`, outside],
        [`4 ${LON} 37 14 37 14 ${LAT} ${LON} ${LAT}`, outside],
        // A diagonal through the point, with the polygon on either side.
        [
          '3 12.36138933897018433 37.11555639549629859 14.36138933897018433 39.11555639549629859 12 39',
          outside,
        ],
        [
          '3 12.36138933897018433 37.11555639549629859 14.36138933897018433 39.11555639549629859 15 37',
          inside,
        ],
        // No area at all.
        [`3 ${LON} ${LAT} ${LON} ${LAT} ${LON} ${LAT}`, outside],
        ['3 13 38 14 38 15 38', outside],
      ]
      for (const [polygon, expected] of rows) {
        await search(`BYPOLYGON ${polygon}`, expected)
      }
    })

    test('a polygon that crosses itself', async () => {
      await search(
        'BYPOLYGON 4 12 37 16 39 16 37 12 39 ASC',
        bulks('Palermo', 'Catania'),
      )
    })

    test('does not wrap at the antimeridian', async () => {
      await search(
        'BYPOLYGON 4 170 -10 -170 -10 -170 10 170 10',
        '*0\r\n',
        world,
      )
      await search(
        'BYPOLYGON 4 -20 -20 120 -20 120 70 -20 70 WITHDIST',
        withDist(
          ['Z', '7525133.8025'],
          ['M', '1036864.0830'],
          ['F', '3039408.4808'],
        ),
        world,
      )
    })

    test('vertices that cancel out leave a centroid of rounding errors', async () => {
      await search(
        'BYPOLYGON 4 -90 -80 90 -80 90 80 -90 80 WITHDIST',
        withDist(['Z', '0.3300'], ['M', '6673578.2370'], ['S', '6673577.8925']),
        world,
      )
    })

    test('RESP3', async () => {
      const resp3 = await RawRedisConnection.connect('127.0.0.1', port)
      try {
        await send(resp3, ['HELLO', '3'])
        await expectReply(
          resp3,
          `GEOSEARCH ${key} ${WEST} WITHDIST WITHCOORD`.split(' '),
          `*1\r\n*3\r\n${bulk('Palermo')}${bulk('16924.0472')}*2\r\n,${LON}\r\n,${LAT}\r\n`,
        )
      } finally {
        resp3.close()
      }
    })

    test('inside MULTI and from a script', async () => {
      await expectReply(conn, ['MULTI'], '+OK\r\n')
      await search(WEST, '+QUEUED\r\n')
      await search('BYPOLYGON 2 12 37 15 37', '+QUEUED\r\n')
      await expectReply(conn, ['EXEC'], `*2\r\n${bulks('Palermo')}${VERTICES}`)
      await expectReply(
        conn,
        [
          'EVAL',
          "return redis.call('GEOSEARCH', KEYS[1], unpack(ARGV))",
          '1',
          key,
          ...WEST.split(' '),
        ],
        bulks('Palermo'),
      )
    })

    test('GEOSEARCHSTORE keeps the geohash, or the distance in meters', async () => {
      const dest = `${tag}:dest`
      const store = (args: string, expected: string, source = key) =>
        expectReply(
          conn,
          ['GEOSEARCHSTORE', dest, source, ...args.split(' ')],
          expected,
        )
      const stored = (...expected: string[]) =>
        expectReply(
          conn,
          ['ZRANGE', dest, '0', '-1', 'WITHSCORES'],
          bulks(...expected),
        )

      await store(BOTH, ':2\r\n')
      await stored('Palermo', '3479099956230698', 'Catania', '3479447370796909')
      await store(`${BOTH} STOREDIST`, ':2\r\n')
      await stored(
        'Catania',
        '7.78503035583421e+4',
        'Palermo',
        '1.0019019920345499e+5',
      )
      // The centroid of this one is rounding errors only, so every digit of
      // sin, cos and atan2 shows.
      await store(
        'BYPOLYGON 4 -90 -80 90 -80 90 80 -90 80 STOREDIST',
        ':3\r\n',
        world,
      )
      await stored(
        'Z',
        '0.3299589265287915',
        'S',
        '6.673577892529631e+6',
        'M',
        '6.673578237013957e+6',
      )

      // Nothing found, or nothing to search: the destination goes away.
      await store('BYPOLYGON 3 0 0 1 0 1 1', ':0\r\n')
      await expectReply(conn, ['EXISTS', dest], ':0\r\n')
      await expectReply(conn, ['SET', dest, 'x'], '+OK\r\n')
      await store(WEST, ':0\r\n', `${tag}:missing`)
      await expectReply(conn, ['EXISTS', dest], ':0\r\n')

      await store('BYPOLYGON 2 12 37 15 37', VERTICES)
      await store(
        `${WEST} WITHDIST`,
        '-ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options\r\n',
      )
    })

    test('argument errors', async () => {
      const rows: [args: string, expected: string][] = [
        ['BYPOLYGON 2 12 37 15 37', VERTICES],
        ['BYPOLYGON 3 12 37 15 37', VERTICES],
        ['BYPOLYGON 0 12 37 15 37 15 39', VERTICES],
        ['BYPOLYGON -1 12 37 15 37 15 39', VERTICES],
        ['BYPOLYGON 2147483647 12 37 15 37 15 39', VERTICES],
        ['BYPOLYGON 2147483648 12 37 15 37 15 39', VERTEX_COUNT],
        ['BYPOLYGON x 12 37 15 37 15 39', VERTEX_COUNT],
        ['BYPOLYGON +3 12 37 15 37 15 39', VERTEX_COUNT],
        ['BYPOLYGON 03 12 37 15 37 15 39', VERTEX_COUNT],
        ['BYPOLYGON 3 12 37 15 37 15 39 12 39', SYNTAX],
        ['ASC DESC ASC BYPOLYGON 3', SYNTAX],
        ['BYPOLYGON 3 a 37 15 37 15 39', '-ERR value is not a valid float\r\n'],
        [
          'BYPOLYGON 3 12 37 15 nan 15 39',
          '-ERR value is not a valid float\r\n',
        ],
        [
          'BYPOLYGON 3 200 37 15 37 15 39',
          '-ERR invalid longitude,latitude pair 200.000000,37.000000\r\n',
        ],
        [
          'BYPOLYGON 3 12 37 15 86 15 39',
          '-ERR invalid longitude,latitude pair 15.000000,86.000000\r\n',
        ],
        [`${WEST} BYRADIUS 1 km`, SYNTAX],
        [`${WEST} BYBOX 1 1 km`, SYNTAX],
        [`BYRADIUS 1 km ${WEST}`, SYNTAX],
        [`BYBOX 1 1 km ${WEST}`, SYNTAX],
        [`${WEST} FROMMEMBER Palermo`, SYNTAX],
        [`${WEST} FROMLONLAT 13 38`, SYNTAX],
        [`FROMMEMBER Palermo ${WEST}`, SYNTAX],
        [`FROMLONLAT 13 38 ${WEST}`, SYNTAX],
        [`FROMMEMBER nope ${WEST}`, '-ERR member nope does not exist\r\n'],
        [`${WEST} STOREDIST`, SYNTAX],
        [`${WEST} COUNT 0`, '-ERR COUNT must be > 0\r\n'],
        [`${WEST} ANY`, '-ERR the ANY argument requires COUNT argument\r\n'],
        [
          'FROMLONLAT 1 1 ASC WITHDIST',
          '-ERR exactly one of BYRADIUS, BYBOX and BYPOLYGON can be specified for GEOSEARCH\r\n',
        ],
        [
          'ASC DESC ASC DESC WITHDIST',
          '-ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for GEOSEARCH\r\n',
        ],
      ]
      for (const [args, expected] of rows) {
        await search(args, expected)
      }
      // The arguments are read for a missing key too, after a wrong-typed one.
      await search('BYPOLYGON 2 12 37 15 37', VERTICES, `${tag}:missing`)
      const text = `${tag}:text`
      await expectReply(conn, ['SET', text, 'x'], '+OK\r\n')
      await search(
        'BYPOLYGON 2 12 37 15 37',
        '-WRONGTYPE Operation against a key holding the wrong kind of value\r\n',
        text,
      )
    })
  })
})

import { asciiUpperCase, asciiUpperToken } from '../../core/ascii-case'
import {
  formatGeoCoordinate,
  type DoubleFormatProfile,
} from '../../core/double-format'
import type { CompatibilityProfile } from '../../core/compatibility/profile'
import { parseString2dToken } from '../../core/double-token'
import type { ParseContext } from '../../core/command-schema'
import { RedisValue } from '../../core/redis-value'
import { RedisResult } from '../../core/redis-result'
import {
  RedisCommandError,
  WrongNumberOfArgumentsError,
  errors,
} from '../../core/redis-error'
import type {
  RedisSortedSetData,
  RedisSortedSetMember,
  StoredView,
} from '../../state/data-types'
import { georadiusGetKeys } from '../../core/key-specs'
import { array, parseClampedInt64Token, parseInt64InRange } from '../helpers'
import { pqsort } from '../pqsort'
import { getSortedMembers } from '../zsets/helpers'
import {
  D_R,
  assertValidCoordinates,
  decodeGeoScore,
  geoDistanceMeters,
  isSupportedGeoUnit,
  metersToUnit,
  unitToMeters,
} from './helpers'
import { atan2, cos, sin } from './libm'
import { geoSearchScoreRanges } from './search-cells'

export type GeoCenter = { lon: number; lat: number }

export type GeoBy =
  | { kind: 'radius'; radiusMeters: number; unit: string }
  | { kind: 'box'; widthMeters: number; heightMeters: number; unit: string }
  | { kind: 'polygon'; vertices: readonly GeoCenter[]; unit: 'm' }

export type GeoOrderCount = {
  order?: 'ASC' | 'DESC'
  count?: { count: number; any: boolean }
}

export type GeoWithFlags = {
  withCoord: boolean
  withDist: boolean
  withHash: boolean
}

export type GeoMatch = {
  member: Buffer
  score: number
  distanceMeters: number
  lon: number
  lat: number
}

/** A GEO* longitude or latitude, read like Redis' `string2d()`. */
export function parseGeoFloatToken(
  token: Buffer,
  profile: CompatibilityProfile,
): number {
  const value = parseString2dToken(token, profile)
  if (value === undefined) throw errors.expectedFloat()
  return value
}

/** extractLongLatOrReply() */
function parseGeoPosition(
  lonTok: Buffer,
  latTok: Buffer,
  profile: CompatibilityProfile,
): GeoCenter {
  const lon = parseGeoFloatToken(lonTok, profile)
  const lat = parseGeoFloatToken(latTok, profile)
  assertValidCoordinates(lon, lat)
  return { lon, lat }
}

function parseGeoUnit(
  token: Buffer | undefined,
  profile: CompatibilityProfile,
): string {
  if (!token) throw errors.syntax()
  const unit = token.toString()
  if (!isSupportedGeoUnit(unit, profile)) {
    throw errors.geoUnsupportedUnit(profile)
  }
  return unit
}

export function parseByRadius(
  radiusTok: Buffer | undefined,
  unitTok: Buffer | undefined,
  profile: CompatibilityProfile,
): GeoBy {
  if (!radiusTok) throw errors.syntax()
  const radius = parseString2dToken(radiusTok, profile)
  if (radius === undefined) throw errors.geoRadiusNotNumeric()
  if (radius < 0) throw errors.geoRadiusNegative()
  const unit = parseGeoUnit(unitTok, profile)
  return { kind: 'radius', radiusMeters: unitToMeters(radius, unit), unit }
}

export function parseByBox(
  widthTok: Buffer | undefined,
  heightTok: Buffer | undefined,
  unitTok: Buffer | undefined,
  profile: CompatibilityProfile,
): GeoBy {
  if (!widthTok) throw errors.syntax()
  const width = parseString2dToken(widthTok, profile)
  if (width === undefined) throw errors.geoWidthNotNumeric()
  if (!heightTok) throw errors.syntax()
  const height = parseString2dToken(heightTok, profile)
  if (height === undefined) throw errors.geoHeightNotNumeric()
  if (width < 0 || height < 0) throw errors.geoBoxNegative()
  const unit = parseGeoUnit(unitTok, profile)
  return {
    kind: 'box',
    widthMeters: unitToMeters(width, unit),
    heightMeters: unitToMeters(height, unit),
    unit,
  }
}

const INT32_MAX = 2n ** 31n - 1n

/** BYPOLYGON's vertex count and vertices, from the tokens after it. */
function parseByPolygon(
  tokens: readonly Buffer[],
  profile: CompatibilityProfile,
): Extract<GeoBy, { kind: 'polygon' }> {
  const count = Number(
    parseInt64InRange(
      tokens[0]!,
      -INT32_MAX - 1n,
      INT32_MAX,
      errors.geoPolygonVertexCount,
    ),
  )
  if (count < 3 || Math.floor((tokens.length - 1) / 2) < count) {
    throw errors.geoPolygonTooFewVertices()
  }
  const vertices: GeoCenter[] = []
  for (let i = 1; i <= count * 2; i += 2) {
    vertices.push(parseGeoPosition(tokens[i]!, tokens[i + 1]!, profile))
  }
  return { kind: 'polygon', vertices, unit: 'm' }
}

/**
 * The center of a BYPOLYGON search, as geohashBoundingBox() computes it: the
 * direction of the sum of the vertices as points on a sphere (valkey@9.0.0
 * geohash_helper.c:111-149).
 */
function polygonCentroid(vertices: readonly GeoCenter[]): GeoCenter {
  let x = 0
  let y = 0
  let z = 0
  for (const vertex of vertices) {
    const lon = vertex.lon * D_R
    const lat = vertex.lat * D_R
    x += cos(lat) * cos(lon)
    y += cos(lat) * sin(lon)
    z += sin(lat)
  }
  return {
    lon: atan2(y, x) / D_R,
    lat: atan2(z, Math.sqrt(x * x + y * y)) / D_R,
  }
}

/**
 * A GEO argument error held back until execute. Real georadiusGeneric()
 * parses its arguments only after the WRONGTYPE check (and, for FROMMEMBER /
 * BYMEMBER, after looking the member up), so a wrong-typed key answers
 * WRONGTYPE whatever the arguments. Arity errors are not deferred.
 */
export function deferGeoParseError(err: unknown): RedisCommandError {
  if (
    !(err instanceof RedisCommandError) ||
    err instanceof WrongNumberOfArgumentsError
  ) {
    throw err
  }
  return err
}

/**
 * The keys a GEORADIUS / GEORADIUSBYMEMBER whose arguments failed to parse is
 * routed and locked by: Redis' georadiusGetKeys() over the raw arguments (the
 * source plus the last STORE / STOREDIST destination), as for a command whose
 * parser throws.
 */
export function georadiusRawKeys(
  commandName: string,
  input: readonly Buffer[],
): Buffer[] {
  return georadiusGetKeys([Buffer.from(commandName), ...input]).map(
    ({ key }) => key,
  )
}

export type GeoFrom =
  | { type: 'member'; member: Buffer }
  | { type: 'lonlat'; lon: number; lat: number }

/** ASC / DESC / COUNT n / ANY as the argument loop reads them. */
export type GeoOrderCountFlags = GeoOrderCount & { any?: boolean }

// Parses a single ASC | DESC | COUNT n | ANY token starting at cursor into
// `acc`. Returns the advanced cursor, or null if the token at cursor isn't
// one of these: the caller decides what to do with an unmatched token. ANY
// is a plain flag wherever it stands; finishOrderCount() checks it has a
// COUNT once the loop is over, as georadiusGeneric() does.
export function tryParseOrderOrCount(
  input: readonly Buffer[],
  cursor: number,
  acc: GeoOrderCountFlags,
): number | null {
  const token = asciiUpperToken(input[cursor])
  if (token === 'ASC') {
    acc.order = 'ASC'
    return cursor + 1
  }
  if (token === 'DESC') {
    acc.order = 'DESC'
    return cursor + 1
  }
  if (token === 'ANY') {
    acc.any = true
    return cursor + 1
  }
  if (token === 'COUNT') {
    const countTok = input[cursor + 1]
    if (!countTok) throw errors.syntax()
    const count = parseClampedInt64Token(countTok)
    if (count <= 0) throw errors.geoCountNotPositive()
    // The last COUNT wins.
    acc.count = { count, any: false }
    return cursor + 2
  }
  return null
}

/** The post-loop `any && !count` check, folding ANY into the COUNT. */
export function finishOrderCount(acc: GeoOrderCountFlags): GeoOrderCount {
  if (!acc.any) return { order: acc.order, count: acc.count }
  if (!acc.count) throw errors.geoAnyRequiresCount()
  return { order: acc.order, count: { count: acc.count.count, any: true } }
}

export type GeoSearchQuery = GeoOrderCount &
  GeoWithFlags & {
    from: GeoFrom
    by: GeoBy
    storeDist: boolean
  }

/**
 * GEOSEARCH / GEOSEARCHSTORE arguments. `lookups` holds every FROMMEMBER
 * member the loop reached, in order, before any argument error: execute
 * looks each one up (when the key exists) before raising `failed`.
 */
export type GeoSearchParse =
  | { lookups: Buffer[]; failed: RedisCommandError }
  | { lookups: Buffer[]; query: GeoSearchQuery }

/**
 * The georadiusGeneric() argument loop for GEOSEARCH (`store` false) and
 * GEOSEARCHSTORE: FROM*, BY* and the options in any order, each clause
 * parsed where it stands and repeatable (the last one wins), then the
 * post-loop checks: STORE with WITH*, no FROM, no BY, ANY without COUNT
 * (redis@8.0.0 geo.c:572-695). BYPOLYGON takes the place of both FROM* and
 * BY* (valkey@9.0.0 geo.c:645-668).
 */
export function parseGeoSearchArgs(
  input: readonly Buffer[],
  start: number,
  ctx: ParseContext,
  store: boolean,
): GeoSearchParse {
  const lookups: Buffer[] = []
  try {
    const acc: GeoOrderCountFlags = {}
    let withCoord = false
    let withDist = false
    let withHash = false
    let storeDist = false
    let lonLat: GeoCenter | undefined
    let by: GeoBy | undefined
    let polygon: ReturnType<typeof parseByPolygon> | undefined
    let cursor = start
    while (cursor < input.length) {
      const advanced = tryParseOrderOrCount(input, cursor, acc)
      if (advanced !== null) {
        cursor = advanced
        continue
      }
      const token = asciiUpperToken(input[cursor])
      // Tokens after this one.
      const left = input.length - cursor - 1
      if (token === 'WITHDIST') {
        withDist = true
      } else if (token === 'WITHHASH') {
        withHash = true
      } else if (token === 'WITHCOORD') {
        withCoord = true
      } else if (token === 'STOREDIST' && store) {
        storeDist = true
      } else if (token === 'FROMMEMBER' && left >= 1 && !lonLat && !polygon) {
        lookups.push(input[cursor + 1]!)
        cursor += 1
      } else if (
        token === 'FROMLONLAT' &&
        left >= 2 &&
        lookups.length === 0 &&
        !polygon
      ) {
        lonLat = parseGeoPosition(
          input[cursor + 1]!,
          input[cursor + 2]!,
          ctx.profile,
        )
        cursor += 2
      } else if (
        token === 'BYRADIUS' &&
        left >= 2 &&
        by?.kind !== 'box' &&
        !polygon
      ) {
        by = parseByRadius(input[cursor + 1], input[cursor + 2], ctx.profile)
        cursor += 2
      } else if (
        token === 'BYBOX' &&
        left >= 3 &&
        by?.kind !== 'radius' &&
        !polygon
      ) {
        by = parseByBox(
          input[cursor + 1],
          input[cursor + 2],
          input[cursor + 3],
          ctx.profile,
        )
        cursor += 3
      } else if (
        token === 'BYPOLYGON' &&
        ctx.profile.has('geosearch.bypolygon') &&
        left >= 2 &&
        !by &&
        !lonLat &&
        lookups.length === 0
      ) {
        polygon = parseByPolygon(input.slice(cursor + 1), ctx.profile)
        cursor += 1 + polygon.vertices.length * 2
      } else {
        throw errors.syntax()
      }
      cursor++
    }

    if (store && (withCoord || withDist || withHash)) {
      throw errors.geoSearchStoreWithOptions(ctx.profile)
    }
    const command = ctx.rawCommand ?? ctx.commandName
    if (polygon) {
      by = polygon
      lonLat = polygonCentroid(polygon.vertices)
    }
    const lastMember = lookups[lookups.length - 1]
    const from: GeoFrom | undefined = lastMember
      ? { type: 'member', member: lastMember }
      : lonLat && { type: 'lonlat', ...lonLat }
    if (!from) throw errors.geoSearchNoFrom(command)
    if (!by) throw errors.geoSearchNoBy(command, ctx.profile)
    const orderCount = finishOrderCount(acc)
    return {
      lookups,
      query: {
        ...orderCount,
        from,
        by,
        withCoord,
        withDist,
        withHash,
        storeDist,
      },
    }
  } catch (err) {
    return { lookups, failed: deferGeoParseError(err) }
  }
}

/**
 * Replays a parsed GEOSEARCH against its key: every FROMMEMBER lookup in
 * argument order (only when the key exists), then the held argument error.
 * Returns null for a missing key, else the query and its center.
 */
export function resolveGeoSearch(
  zset: StoredView<RedisSortedSetData> | null | undefined,
  parsed: GeoSearchParse,
  profile: CompatibilityProfile,
): { query: GeoSearchQuery; center: GeoCenter } | null {
  let center: GeoCenter | undefined
  if (zset) {
    for (const member of parsed.lookups) {
      center = resolveCenterFromMember(zset, member, profile)
    }
  }
  if ('failed' in parsed) throw parsed.failed
  if (!zset) return null
  const { query } = parsed
  if (query.from.type === 'lonlat') {
    center = { lon: query.from.lon, lat: query.from.lat }
  }
  if (!center) throw errors.syntax()
  return { query, center }
}

export type GeoRadiusFlags = GeoOrderCount & {
  withCoord: boolean
  withDist: boolean
  withHash: boolean
  store?: Buffer
  storeDist?: Buffer
}

// Shared WITH*/ASC|DESC/COUNT[/STORE/STOREDIST] tail for GEORADIUS[BYMEMBER]
// [_RO]. `allowStore` is false for the _RO variants, where STORE/STOREDIST
// aren't recognized at all (falls through to a generic syntax error, matching
// real Redis) rather than being accepted and then rejected.
export function parseGeoRadiusFlags(
  input: readonly Buffer[],
  cursor: number,
  allowStore: boolean,
  profile: CompatibilityProfile,
): [GeoRadiusFlags, number] {
  const options: GeoOrderCountFlags = {}
  let withCoord = false
  let withDist = false
  let withHash = false
  let store: Buffer | undefined
  let storeDist: Buffer | undefined

  while (cursor < input.length) {
    const advanced = tryParseOrderOrCount(input, cursor, options)
    if (advanced !== null) {
      cursor = advanced
      continue
    }
    const token = asciiUpperCase(input[cursor]!.toString())
    if (token === 'WITHCOORD') {
      withCoord = true
      cursor++
      continue
    }
    if (token === 'WITHDIST') {
      withDist = true
      cursor++
      continue
    }
    if (token === 'WITHHASH') {
      withHash = true
      cursor++
      continue
    }
    if (allowStore && token === 'STORE') {
      const dest = input[cursor + 1]
      if (!dest) throw errors.syntax()
      // The last STORE / STOREDIST wins, key and kind, as in Redis.
      store = dest
      storeDist = undefined
      cursor += 2
      continue
    }
    if (allowStore && token === 'STOREDIST') {
      const dest = input[cursor + 1]
      if (!dest) throw errors.syntax()
      storeDist = dest
      store = undefined
      cursor += 2
      continue
    }
    throw errors.syntax()
  }

  if ((store || storeDist) && (withCoord || withDist || withHash)) {
    throw errors.geoRadiusStoreWithOptions(profile)
  }
  const orderCount = finishOrderCount(options)

  return [
    { ...orderCount, withCoord, withDist, withHash, store, storeDist },
    cursor,
  ]
}

/**
 * geohashGetDistanceIfInPolygon(): the even-odd rule on plain coordinates,
 * operation for operation, so a point on an edge falls on the same side.
 */
function isInPolygon(
  point: GeoCenter,
  vertices: readonly GeoCenter[],
): boolean {
  let inside = false
  let b = vertices[vertices.length - 1]!
  for (const a of vertices) {
    if (
      a.lat > point.lat !== b.lat > point.lat &&
      point.lon <
        ((b.lon - a.lon) * (point.lat - a.lat)) / (b.lat - a.lat) + a.lon
    ) {
      inside = !inside
    }
    b = a
  }
  return inside
}

// geoWithinShape(): the radius test is geohashGetDistanceIfInRadiusWGS84()
// (center first) and the box test geohashGetDistanceIfInRectangle(), which
// compares the latitude distance and the longitude distance at the point's
// latitude against half the height / width. Redis 7.0.6+ computes the former
// with geohashGetLatDistance(); geoDistanceMeters() on a same-longitude pair
// is that same expression there, and the full haversine on older servers.
function withinBy(
  center: GeoCenter,
  point: GeoCenter,
  by: GeoBy,
  profile: CompatibilityProfile,
): number | null {
  if (by.kind === 'radius') {
    const dist = geoDistanceMeters(
      center.lon,
      center.lat,
      point.lon,
      point.lat,
      profile,
    )
    return dist > by.radiusMeters ? null : dist
  }

  if (by.kind === 'polygon') {
    if (!isInPolygon(point, by.vertices)) return null
    return geoDistanceMeters(
      center.lon,
      center.lat,
      point.lon,
      point.lat,
      profile,
    )
  }

  const latDist = geoDistanceMeters(
    point.lon,
    point.lat,
    point.lon,
    center.lat,
    profile,
  )
  if (latDist > by.heightMeters / 2) return null
  const lonDist = geoDistanceMeters(
    point.lon,
    point.lat,
    center.lon,
    point.lat,
    profile,
  )
  if (lonDist > by.widthMeters / 2) return null
  return geoDistanceMeters(
    center.lon,
    center.lat,
    point.lon,
    point.lat,
    profile,
  )
}

export function resolveCenterFromMember(
  zset: StoredView<RedisSortedSetData>,
  member: Buffer,
  profile: CompatibilityProfile,
): GeoCenter {
  const entry = zset.members.get(member.toString('hex'))
  if (!entry) throw errors.geoMissingMember(member, profile)
  return decodeGeoScore(entry.score)
}

/**
 * membersOfAllNeighbors(): the members of each cell the search covers, in
 * score order, kept when they are within the shape. The cells decide more than
 * the order: a score outside all of them (a negative one, or the far side of
 * the antimeridian from longitude 180) is not found, however near it decodes.
 */
export function collectMatches(
  zset: StoredView<RedisSortedSetData> | null,
  center: GeoCenter,
  by: GeoBy,
  profile: CompatibilityProfile,
): GeoMatch[] {
  if (!zset) return []
  const matches: GeoMatch[] = []
  const entries = getSortedMembers(zset)
  for (const { min, max } of geoSearchScoreRanges(center, by, profile)) {
    for (const entry of entries) {
      if (entry.score < min || entry.score >= max) continue
      const point = decodeGeoScore(entry.score)
      const distanceMeters = withinBy(center, point, by, profile)
      if (distanceMeters === null) continue
      matches.push({
        member: entry.member,
        score: entry.score,
        distanceMeters,
        lon: point.lon,
        lat: point.lat,
      })
    }
  }
  return matches
}

// The first `count` matches by distance. When that is all of them, members at
// the same distance keep the order they were found in, either way; below that,
// georadiusGeneric() sorts with pqsort(), which orders them its own way (#745).
function sortByDistance(
  matches: GeoMatch[],
  order: 'ASC' | 'DESC',
  count = matches.length,
): GeoMatch[] {
  const sign = order === 'DESC' ? -1 : 1
  const compare = (a: GeoMatch, b: GeoMatch) =>
    sign * (a.distanceMeters - b.distanceMeters)
  const sorted = matches.slice()
  if (count >= matches.length) return sorted.sort(compare)
  pqsort(sorted, compare, 0, count - 1)
  return sorted.slice(0, count)
}

// Plain COUNT (no ASC/DESC) defaults to nearest-first; COUNT ANY takes the
// first N found, cell by cell, and only sorts those if ASC/DESC was given.
export function orderAndLimit(
  matches: GeoMatch[],
  options: GeoOrderCount,
): GeoMatch[] {
  if (options.count?.any) {
    const limited = matches.slice(0, options.count.count)
    return options.order ? sortByDistance(limited, options.order) : limited
  }

  if (!options.order && !options.count) return matches
  return sortByDistance(matches, options.order ?? 'ASC', options.count?.count)
}

export function buildSearchReply(
  matches: GeoMatch[],
  flags: GeoWithFlags,
  unit: string,
  profile: DoubleFormatProfile,
): RedisResult {
  if (!flags.withCoord && !flags.withDist && !flags.withHash) {
    return array(matches.map(m => RedisValue.bulkString(m.member)))
  }

  return array(
    matches.map(m => {
      const parts: RedisValue[] = [RedisValue.bulkString(m.member)]
      if (flags.withDist) {
        parts.push(
          RedisValue.bulkString(
            Buffer.from(metersToUnit(m.distanceMeters, unit).toFixed(4)),
          ),
        )
      }
      if (flags.withHash) {
        // `addReplyLongLong(c, gp->score)`: the cast drops a fraction.
        parts.push(RedisValue.integer(Math.trunc(m.score)))
      }
      if (flags.withCoord) {
        parts.push(
          RedisValue.array([
            RedisValue.double(m.lon, formatGeoCoordinate(m.lon, profile)),
            RedisValue.double(m.lat, formatGeoCoordinate(m.lat, profile)),
          ]),
        )
      }
      return RedisValue.array(parts)
    }),
  )
}

// STOREDIST stores the query-unit distance as the score instead of the
// geohash; without it the original geohash score is reused as-is (not
// re-derived from the decoded lon/lat, which would lose precision).
export function buildStoreMembers(
  matches: GeoMatch[],
  storeDist: boolean,
  unit: string,
): Map<string, RedisSortedSetMember> {
  return new Map(
    matches.map(m => [
      m.member.toString('hex'),
      {
        member: Buffer.from(m.member),
        score: storeDist ? metersToUnit(m.distanceMeters, unit) : m.score,
      },
    ]),
  )
}

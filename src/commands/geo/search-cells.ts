import type { CompatibilityProfile } from '../../core/compatibility/profile'
import {
  D_R,
  EARTH_RADIUS_M,
  GEO_LAT_MAX,
  GEO_STEP_MAX,
  decodeGeoCell,
  encodeGeoCell,
  geoDistanceMeters,
  type GeoCellArea,
} from './helpers'
import type { GeoBy, GeoCenter } from './search-core'

/**
 * Which scores a GEO search looks at: a port of
 * geohashCalculateAreasByShapeWGS84() (geohash_helper.c) and
 * scoresOfGeoHashBox() / membersOfAllNeighbors() (geo.c), the same on every
 * version. The search covers the geohash cell of the center and its eight
 * neighbors, at a cell size picked from the radius, and reads the members of
 * each cell as one score range.
 */
export type ScoreRange = { min: number; max: number }

const LON_BITS = 0xaaaaaaaaaaaaaaaan
const LAT_BITS = 0x5555555555555555n

const MERCATOR_MAX = 20037726.37

type Move = -1 | 0 | 1

/** In membersOfAllNeighbors() order, which is the order of the reply. */
const CELLS: readonly { lon: Move; lat: Move }[] = [
  { lon: 0, lat: 0 },
  { lon: 0, lat: 1 },
  { lon: 0, lat: -1 },
  { lon: 1, lat: 0 },
  { lon: -1, lat: 0 },
  { lon: 1, lat: 1 },
  { lon: -1, lat: 1 },
  { lon: 1, lat: -1 },
  { lon: -1, lat: -1 },
]

/** geohashEstimateStepsByRadius() */
function estimateStep(rangeMeters: number, lat: number): number {
  if (rangeMeters === 0) return GEO_STEP_MAX
  let step = 1
  for (let range = rangeMeters; range < MERCATOR_MAX; range *= 2) step++
  step -= 2

  // Wider range towards the poles.
  if (Math.abs(lat) > 66) step--
  if (Math.abs(lat) > 80) step--
  return Math.min(Math.max(step, 1), GEO_STEP_MAX)
}

/** geohashBoundingBox() */
function boundingBox(center: GeoCenter, by: GeoBy): GeoCellArea {
  if (by.kind === 'polygon') {
    const lons = by.vertices.map(vertex => vertex.lon)
    const lats = by.vertices.map(vertex => vertex.lat)
    const least = (a: number, b: number) => Math.min(a, b)
    const most = (a: number, b: number) => Math.max(a, b)
    return {
      lonMin: lons.reduce(least),
      lonMax: lons.reduce(most),
      latMin: lats.reduce(least),
      latMax: lats.reduce(most),
    }
  }
  const width = by.kind === 'radius' ? by.radiusMeters : by.widthMeters / 2
  const height = by.kind === 'radius' ? by.radiusMeters : by.heightMeters / 2
  const latDelta = height / EARTH_RADIUS_M / D_R
  // The edge nearer the pole spans more degrees of longitude.
  const edge = center.lat < 0 ? center.lat - latDelta : center.lat + latDelta
  const lonDelta = width / EARTH_RADIUS_M / Math.cos(edge * D_R) / D_R
  return {
    lonMin: center.lon - lonDelta,
    lonMax: center.lon + lonDelta,
    latMin: center.lat - latDelta,
    latMax: center.lat + latDelta,
  }
}

/** The distance the cells must reach, which picks their size. */
function searchRadiusMeters(
  center: GeoCenter,
  by: GeoBy,
  box: GeoCellArea,
  profile: CompatibilityProfile,
): number {
  if (by.kind === 'radius') return by.radiusMeters
  if (by.kind === 'box') {
    return Math.sqrt((by.widthMeters / 2) ** 2 + (by.heightMeters / 2) ** 2)
  }
  // From the centroid to the farthest corner of the bounding box.
  const corner = (lon: number, lat: number) =>
    geoDistanceMeters(center.lon, center.lat, lon, lat, profile)
  return Math.max(
    corner(box.lonMin, box.latMax),
    corner(box.lonMax, box.latMax),
    corner(box.lonMin, box.latMin),
    corner(box.lonMax, box.latMin),
  )
}

/** geohash_move_x() / geohash_move_y(): one cell over, wrapping at the limits. */
function moveAxis(
  bits: bigint,
  axis: bigint,
  other: bigint,
  move: Move,
  step: number,
): bigint {
  if (move === 0) return bits
  const unused = BigInt(64 - step * 2)
  const carry = other >> unused
  const value = bits & axis
  const moved = move > 0 ? value + carry + 1n : (value | carry) - (carry + 1n)
  return (moved & (axis >> unused)) | (bits & other)
}

function neighbor(
  bits: bigint,
  move: { lon: Move; lat: Move },
  step: number,
): bigint {
  const lonMoved = moveAxis(bits, LON_BITS, LAT_BITS, move.lon, step)
  return moveAxis(lonMoved, LAT_BITS, LON_BITS, move.lat, step)
}

/** Whether the four side neighbors reach past the box. */
function neighborsCover(bits: bigint, step: number, box: GeoCellArea): boolean {
  const area = (lon: Move, lat: Move) =>
    decodeGeoCell(neighbor(bits, { lon, lat }, step), step)
  return !(
    area(0, 1).latMax < box.latMax ||
    area(0, -1).latMin > box.latMin ||
    area(1, 0).lonMax < box.lonMax ||
    area(-1, 0).lonMin > box.lonMin
  )
}

export function geoSearchScoreRanges(
  center: GeoCenter,
  by: GeoBy,
  profile: CompatibilityProfile,
): ScoreRange[] {
  // Only the centroid of a polygon near a pole gets past the limits.
  // geohashEncode() refuses it and real Valkey 9.0 goes on with whatever cell
  // the search before left on the stack: with none, it finds nothing.
  if (Math.abs(center.lat) > GEO_LAT_MAX) return []

  const box = boundingBox(center, by)
  const radiusMeters = searchRadiusMeters(center, by, box, profile)

  let step = estimateStep(radiusMeters, center.lat)
  let bits = encodeGeoCell(center.lon, center.lat, step)
  if (step > 1 && !neighborsCover(bits, step, box)) {
    step--
    bits = encodeGeoCell(center.lon, center.lat, step)
  }

  // From step 2 a side is left out when the center cell already covers it.
  const area = decodeGeoCell(bits, step)
  const skipped = (move: { lon: Move; lat: Move }) =>
    step >= 2 &&
    ((move.lat < 0 && area.latMin < box.latMin) ||
      (move.lat > 0 && area.latMax > box.latMax) ||
      (move.lon < 0 && area.lonMin < box.lonMin) ||
      (move.lon > 0 && area.lonMax > box.lonMax))

  const align = BigInt(GEO_STEP_MAX * 2 - step * 2)
  const ranges: ScoreRange[] = []
  let previous: bigint | undefined
  for (const move of CELLS) {
    if (skipped(move)) continue
    const cell = neighbor(bits, move, step)
    // With few, huge cells two neighbors can be the same one. Real Redis only
    // compares with the last neighbor read, never with the center cell.
    if (cell === previous) continue
    ranges.push({
      min: Number(cell << align),
      max: Number((cell + 1n) << align),
    })
    if (move.lon !== 0 || move.lat !== 0) previous = cell
  }
  return ranges
}

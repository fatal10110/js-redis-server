import assert from 'node:assert'
import { describe, test } from 'node:test'
import { geoSearchScoreRanges } from '../src/commands/geo/search-cells'
import { resolveCompatibilityProfile } from '../src/core/compatibility'

describe('geo search cells', () => {
  // Not an integration test: the real reply depends on the search before it.
  test('a polygon centered past the latitude limit covers no cell', () => {
    const profile = resolveCompatibilityProfile('valkey-9.0')
    const vertices = [-180, -60, 60, 180].map(lon => ({ lon, lat: 80 }))
    const by = { kind: 'polygon', vertices, unit: 'm' } as const
    for (const lat of [86, -86]) {
      assert.deepStrictEqual(
        geoSearchScoreRanges({ lon: 180, lat }, by, profile),
        [],
      )
    }
    assert.notStrictEqual(
      geoSearchScoreRanges({ lon: 180, lat: 85 }, by, profile).length,
      0,
    )
  })
})

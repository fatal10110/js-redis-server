import { defineCommand } from '../../core/command-definition'
import { t } from '../../core/command-schema'
import { errors } from '../../core/redis-error'
import { bulk } from '../helpers'
import {
  decodeGeoScore,
  geoDistanceMeters,
  isSupportedGeoUnit,
  metersToUnit,
} from './helpers'

export const geodistCommand = defineCommand({
  name: 'geodist',
  schema: t.object({
    key: t.key(),
    member1: t.bulk(),
    member2: t.bulk(),
    unit: t.optionalLast(t.string()),
  }),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const unit = args.unit ?? 'm'
    const profile = ctx.server.profile
    if (!isSupportedGeoUnit(unit, profile)) {
      throw errors.geoUnsupportedUnit(profile)
    }

    const zset = ctx.db.readSortedSet(args.key)
    const entry1 = zset?.members.get(args.member1.toString('hex'))
    const entry2 = zset?.members.get(args.member2.toString('hex'))
    if (!entry1 || !entry2) return bulk(null)

    const pos1 = decodeGeoScore(entry1.score)
    const pos2 = decodeGeoScore(entry2.score)
    const meters = geoDistanceMeters(
      pos1.lon,
      pos1.lat,
      pos2.lon,
      pos2.lat,
      profile,
    )
    return bulk(Buffer.from(metersToUnit(meters, unit).toFixed(4)))
  },
})

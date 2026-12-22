import { asciiUpperCase } from '../../core/ascii-case'
import { defineCommand } from '../../core/command-definition'
import { t, type ParseContext } from '../../core/command-schema'
import { parseString2dToken } from '../../core/double-token'
import { WrongNumberOfArgumentsError, errors } from '../../core/redis-error'
import { integer } from '../helpers'
import { zsetEncodingRules } from '../zsets/helpers'
import { assertValidCoordinates, encodeGeoScore } from './helpers'

type GeoPoint = { lon: number; lat: number; member: Buffer }
type GeoAddOptions = { nx: boolean; xx: boolean; ch: boolean }
type GeoAddArgs = { key: Buffer; options: GeoAddOptions; points: GeoPoint[] }

function parseFloatToken(token: Buffer, ctx: ParseContext): number {
  const value = parseString2dToken(token, ctx.profile)
  if (value === undefined) throw errors.expectedFloat()
  return value
}

function createGeoAddSchema() {
  return t.custom<GeoAddArgs>(
    { min: 4, keys: [0] },
    (input: readonly Buffer[], index: number, ctx: ParseContext) => {
      const key = input[index]
      if (!key) throw new WrongNumberOfArgumentsError(ctx.commandName)

      let cursor = index + 1
      if (input.length - cursor < 3) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }

      const options: GeoAddOptions = { nx: false, xx: false, ch: false }
      while (cursor < input.length) {
        const token = asciiUpperCase(input[cursor]!.toString())
        if (token === 'NX') {
          options.nx = true
          cursor++
          continue
        }
        if (token === 'XX') {
          options.xx = true
          cursor++
          continue
        }
        if (token === 'CH') {
          options.ch = true
          cursor++
          continue
        }
        break
      }

      const remaining = input.length - cursor
      if (options.nx && options.xx) throw errors.syntax()
      if (remaining === 0 || remaining % 3 !== 0) {
        throw errors.syntax()
      }

      const points: GeoPoint[] = []
      while (cursor < input.length) {
        const lon = parseFloatToken(input[cursor]!, ctx)
        const lat = parseFloatToken(input[cursor + 1]!, ctx)
        assertValidCoordinates(lon, lat)
        points.push({ lon, lat, member: input[cursor + 2]! })
        cursor += 3
      }

      return { value: { key, options, points }, nextIndex: input.length }
    },
  )
}

export const geoaddCommand = defineCommand({
  name: 'geoadd',
  // GEOADD rewrites itself into ZADD (geo.c), which publishes the event.
  notifyEvent: 'zadd',
  schema: createGeoAddSchema(),
  flags: ['write', 'denyoom'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    // Real GEOADD rewrites itself into a ZADD, so it shares ZADD's encoding
    // rules (#512).
    const rules = zsetEncodingRules(ctx.server)
    const replyCount = ctx.db.updateSortedSet(args.key, zset => {
      zset.prepareForAdd(
        args.points.map(point => point.member),
        rules,
      )
      let count = 0
      for (const { lon, lat, member } of args.points) {
        const score = encodeGeoScore(lon, lat)
        const existing = zset.getMember(member)

        if (!existing && args.options.xx) continue
        if (existing && args.options.nx) continue

        const { added, scoreChanged } = zset.addScore(member, score, rules)
        if (added || (args.options.ch && scoreChanged)) count++
      }
      return count
    })
    return integer(replyCount)
  },
})

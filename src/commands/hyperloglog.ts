import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import {
  estimateCardinality,
  HLL_REGISTERS,
  HyperLogLog,
  isHyperLogLogValue,
  type HyperLogLogRules,
} from '../core/hyperloglog-value'
import type { RedisExecutionContext } from '../core/redis-context'
import { errors } from '../core/redis-error'
import { configuredHllSparseMaxBytes } from './config'
import { ensureStringOrMissing, integer, simpleString } from './helpers'

function hllRules(ctx: RedisExecutionContext): HyperLogLogRules {
  return {
    sparseMaxBytes: configuredHllSparseMaxBytes(ctx.server),
    checksOverflow: ctx.server.profile.has('hyperloglog.overflow-check'),
  }
}

// Fetches a copy of the HyperLogLog at a key. Returns null for a missing key
// (treated as an empty HLL by callers). Throws WRONGTYPE for a non-string key,
// or the HLL-specific WRONGTYPE for a string that isn't a HyperLogLog.
function getHllOrThrow(
  ctx: RedisExecutionContext,
  key: Buffer,
): HyperLogLog | null {
  const existing = ensureStringOrMissing(ctx.db, key)
  if (!existing) {
    return null
  }
  if (!isHyperLogLogValue(existing)) {
    throw errors.invalidHll()
  }
  // HyperLogLog edits its value in place, a stored one never changes.
  return new HyperLogLog(Buffer.from(existing), hllRules(ctx))
}

function mergeInto(dest: Uint8Array, source: Uint8Array): void {
  for (let i = 0; i < HLL_REGISTERS; i++) {
    if (source[i]! > dest[i]!) {
      dest[i] = source[i]!
    }
  }
}

// --- PFADD -------------------------------------------------------------

export const pfaddCommand = defineCommand({
  name: 'pfadd',
  schema: t.object({ key: t.key(), elements: t.variadic(t.bulk()) }),
  flags: ['write', 'denyoom', 'fast'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const existing = getHllOrThrow(ctx, args.key)
    const hll = existing ?? HyperLogLog.create(hllRules(ctx))

    let altered = existing === null
    try {
      for (const element of args.elements) {
        if (hll.add(element)) {
          altered = true
        }
      }
    } catch (error) {
      // A corrupted value keeps the elements added before the one that failed,
      // without a signal: real Redis changes the string in place.
      if (altered) {
        ctx.db.setString(args.key, hll.value, {
          keepTtl: true,
          encoding: 'raw',
          unsignalled: true,
        })
      }
      throw error
    }

    if (altered) {
      hll.invalidateCount()
      ctx.db.setString(args.key, hll.value, {
        keepTtl: true,
        encoding: 'raw',
      })
    }
    return integer(altered ? 1 : 0)
  },
})

// --- PFCOUNT -------------------------------------------------------------

export const pfcountCommand = defineCommand({
  name: 'pfcount',
  schema: t.object({ keys: t.variadic(t.key(), { min: 1 }) }),
  flags: ['readonly'],
  keys: args => args.keys,
  execute: (args, ctx) => {
    if (args.keys.length === 1) {
      const key = args.keys[0]!
      const hll = getHllOrThrow(ctx, key)
      if (!hll) {
        return integer(0)
      }
      if (hll.storedCount !== null) {
        return integer(hll.storedCount)
      }

      // Storing the count modifies the key: it dirties a WATCH and
      // invalidates tracking clients, but publishes no notification.
      const count = hll.count()
      hll.storeCount(count)
      ctx.db.setString(key, hll.value, {
        keepTtl: true,
        encoding: 'raw',
      })
      return integer(count)
    }

    const merged = new Uint8Array(HLL_REGISTERS)
    for (const key of args.keys) {
      const source = getHllOrThrow(ctx, key)
      if (source) {
        mergeInto(merged, source.registers())
      }
    }
    return integer(estimateCardinality(merged))
  },
})

// --- PFMERGE -------------------------------------------------------------

export const pfmergeCommand = defineCommand({
  name: 'pfmerge',
  notifyEvent: 'pfadd',
  schema: t.object({
    destKey: t.key(),
    sourceKeys: t.variadic(t.key()),
  }),
  flags: ['write', 'denyoom'],
  keys: args => [args.destKey, ...args.sourceKeys],
  execute: (args, ctx) => {
    const merged = new Uint8Array(HLL_REGISTERS)
    let dense = false
    for (const key of [args.destKey, ...args.sourceKeys]) {
      const source = getHllOrThrow(ctx, key)
      if (source) {
        dense ||= source.dense
        mergeInto(merged, source.registers())
      }
    }

    // The registers are raised in the destination's own value, which stays
    // sparse unless an input is dense or it outgrows the sparse encoding.
    const dest =
      getHllOrThrow(ctx, args.destKey) ?? HyperLogLog.create(hllRules(ctx))
    if (dense) {
      dest.makeDense()
    }
    for (let i = 0; i < HLL_REGISTERS; i++) {
      if (merged[i]! > 0) {
        dest.raise(i, merged[i]!)
      }
    }
    dest.invalidateCount()

    ctx.db.setString(args.destKey, dest.value, {
      keepTtl: true,
      encoding: 'raw',
    })
    return simpleString('OK')
  },
})

export const hyperloglogCommands = [
  pfaddCommand,
  pfcountCommand,
  pfmergeCommand,
]

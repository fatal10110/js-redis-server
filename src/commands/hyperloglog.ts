import { asciiLowerCase } from '../core/ascii-case'
import {
  defineCommand,
  type CommandDocumentation,
} from '../core/command-definition'
import { t } from '../core/command-schema'
import {
  estimateCardinality,
  HLL_REGISTERS,
  HyperLogLog,
  isHyperLogLogValue,
  type HyperLogLogRules,
} from '../core/hyperloglog-value'
import type { RedisExecutionContext } from '../core/redis-context'
import { errors, RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import { encodeRedisValue } from '../core/resp-encoder'
import { asCString } from '../core/subcommand-errors'
import type { RedisServerState } from '../state'
import { configuredHllSparseMaxBytes } from './config'
import {
  array,
  bulk,
  ensureStringOrMissing,
  integer,
  ok,
  simpleString,
} from './helpers'
import { commandKeyArgument } from './introspection'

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

// --- PFDEBUG / PFSELFTEST ------------------------------------------------

function internalDocs(
  summary: string,
  args?: CommandDocumentation['arguments'],
): CommandDocumentation {
  return {
    summary,
    since: '2.8.9',
    group: 'hyperloglog',
    complexity: 'N/A',
    arguments: args,
  }
}

const PFDEBUG_SUMMARY = 'Internal commands for debugging HyperLogLog values'
const PFDEBUG_ARGUMENTS = [
  { name: 'subcommand', type: 'string' },
  commandKeyArgument('key', 0),
]
const PFSELFTEST_SUMMARY = 'An internal command for testing HyperLogLog values'

/**
 * The servers PFDEBUG SIMD OFF was sent to. The mock has nothing to switch:
 * only the replies of PFDEBUG SIMD tell.
 */
const simdDisabled = new WeakSet<RedisServerState>()

/**
 * PFDEBUG SIMD ON | OFF answers the new state. Anything else gets an error and
 * then the state as well, two replies to one command, as on a real server.
 */
function switchSimd(value: Buffer, ctx: RedisExecutionContext): RedisResult {
  const name = asciiLowerCase(asCString(value).toString('latin1'))
  if (name === 'on') {
    simdDisabled.delete(ctx.server)
  } else if (name === 'off') {
    simdDisabled.add(ctx.server)
  }
  const state = simpleString(
    simdDisabled.has(ctx.server) ? 'disabled' : 'enabled',
  )
  if (name === 'on' || name === 'off') {
    return state
  }

  const error = RedisValue.error('Argument must be ON or OFF', 'ERR')
  const encoding = {
    version: ctx.session.protocolVersion,
    profile: ctx.server.profile,
  }
  return RedisResult.preEncoded(
    error,
    Buffer.concat([
      encodeRedisValue(error, encoding),
      encodeRedisValue(state.value, encoding),
    ]),
    { trailingFrames: [state.value] },
  )
}

/**
 * PFDEBUG GETREG | DECODE | ENCODING | TODENSE key (hyperloglog.c
 * pfdebugCommand()). The key is checked before the subcommand.
 */
export const pfdebugCommand = defineCommand({
  name: 'pfdebug',
  schema: t.object({
    subcommand: t.bulk(),
    key: t.key(),
    extra: t.variadic(t.bulk()),
  }),
  flags: ['write', 'denyoom', 'admin'],
  introspection: {
    // Before Redis 7.0.1 extra arguments are left to the subcommand.
    arity: profile => (profile.has('pfdebug.fixed-arity') ? 3 : -3),
    docs: internalDocs(
      `${PFDEBUG_SUMMARY}.`,
      PFDEBUG_ARGUMENTS.map(arg => ({ ...arg, displayText: arg.name })),
    ),
    forProfile: profile =>
      profile.has('docs.summary-7.2-wording')
        ? undefined
        : {
            docs: internalDocs(
              PFDEBUG_SUMMARY,
              profile.has('pfdebug.fixed-arity')
                ? PFDEBUG_ARGUMENTS
                : undefined,
            ),
          },
  },
  keys: args => [args.key],
  execute: ({ subcommand, key, extra }, ctx) => {
    // A C string on the real servers, compared and echoed up to its first NUL.
    const typed = asCString(subcommand).toString('latin1')
    const name = asciiLowerCase(typed)
    if (name === 'simd' && ctx.server.profile.has('pfdebug.simd')) {
      return switchSimd(key, ctx)
    }

    const hll = getHllOrThrow(ctx, key)
    if (!hll) {
      throw new RedisCommandError('The specified key does not exist')
    }
    // Real Redis makes the string raw before it reads the subcommand.
    ctx.db.setString(key, hll.value, {
      keepTtl: true,
      encoding: 'raw',
      unsignalled: true,
    })

    const convert = (): boolean => {
      if (hll.dense) {
        return false
      }
      hll.makeDense()
      ctx.db.setString(key, hll.value, {
        keepTtl: true,
        encoding: 'raw',
        propagateOnly: true,
      })
      return true
    }

    const run = {
      getreg: () => {
        convert()
        return array(Array.from(hll.registers(), RedisValue.integer))
      },
      decode: () => {
        if (hll.dense) {
          throw new RedisCommandError('HLL encoding is not sparse')
        }
        return bulk(Buffer.from(hll.describeOpcodes()))
      },
      encoding: () => simpleString(hll.dense ? 'dense' : 'sparse'),
      todense: () => integer(convert() ? 1 : 0),
    }
    if (!Object.hasOwn(run, name)) {
      throw new RedisCommandError(
        Buffer.from(`Unknown PFDEBUG subcommand '${typed}'`, 'latin1'),
      )
    }
    if (extra.length > 0) {
      throw new RedisCommandError(
        Buffer.from(
          `Wrong number of arguments for the '${typed}' subcommand`,
          'latin1',
        ),
      )
    }
    return run[name as keyof typeof run]()
  },
})

/** Real Redis checks its registers and its estimates, which takes seconds. */
export const pfselftestCommand = defineCommand({
  name: 'pfselftest',
  schema: t.object({}),
  flags: ['admin'],
  introspection: {
    docs: internalDocs(`${PFSELFTEST_SUMMARY}.`),
    forProfile: profile =>
      profile.has('docs.summary-7.2-wording')
        ? undefined
        : { docs: internalDocs(PFSELFTEST_SUMMARY) },
  },
  keys: () => [],
  execute: () => ok(),
})

export const hyperloglogCommands = [
  pfaddCommand,
  pfcountCommand,
  pfmergeCommand,
  pfdebugCommand,
  pfselftestCommand,
]

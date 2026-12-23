import { asciiLowerCase, asciiUpperCase } from '../core/ascii-case'
import {
  defineCommand,
  type CommandDocumentation,
} from '../core/command-definition'
import { t } from '../core/command-schema'
import type { CompatibilityProfile } from '../core/compatibility/profile'
import { scanDoubleToken } from '../core/double-token'
import type { RedisExecutionContext } from '../core/redis-context'
import { errors, RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import { subcommandSyntaxError } from '../core/subcommand-errors'
import type { RedisListData, RedisServerState, StoredView } from '../state'
import type { KeyAccess } from '../state/key-access'
import { loadRdbFile, saveRdbFile } from '../state/rdb/file'
import {
  quicklistNodeSizes,
  rdbFormatFor,
  serializeValue,
} from '../state/rdb/payload'
import { configuredEncodingLimits, configuredMaxMemory } from './config'
import { ok } from './helpers'
import { encodingName, referenceCount } from './object'

const docs = (summary: string): CommandDocumentation => ({
  summary,
  since: '1.0.0',
  group: 'server',
  complexity: 'Depends on subcommand.',
})

/**
 * DEBUG SLEEP | RELOAD | OBJECT (#119, debug.c debugCommand()). Any other
 * subcommand, and a wrong argument count, is one and the same error. From
 * Redis 7.0 the server refuses DEBUG as a whole unless it was started with
 * `enable-debug-command` (`createProtectedCommandPolicy`).
 */
export const debugCommand = defineCommand({
  name: 'debug',
  schema: t.object({
    subcommand: t.bulk(),
    args: t.variadic(t.bulk()),
  }),
  flags: ['admin', 'noscript'],
  introspection: {
    docs: docs('A container for debugging commands.'),
    forProfile: profile =>
      profile.has('docs.summary-7.2-wording')
        ? undefined
        : { docs: docs('A container for debugging commands') },
  },
  keys: () => [],
  execute: ({ subcommand, args }, ctx) => {
    const { profile } = ctx.server
    const name = asciiLowerCase(subcommand.toString('latin1'))
    if (name === 'sleep' && args.length === 1) {
      return sleep(args[0], ctx.server)
    }
    if (name === 'reload') {
      return reload(args, ctx)
    }
    if (
      name === 'object' &&
      (args.length === 1 ||
        (args.length === 2 && profile.has('debug.object-fast')))
    ) {
      return describeObject(args[0], args[1], ctx)
    }
    throw subcommandSyntaxError('DEBUG', subcommand, profile)
  },
})

/** `setTimeout` takes at most a signed 32-bit delay. */
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1

/**
 * DEBUG SLEEP blocks the real server's only thread. Here the command keeps its
 * turn instead of parking, so no other client of this server is served.
 */
async function sleep(
  seconds: Buffer,
  server: RedisServerState,
): Promise<RedisResult> {
  const micros = Math.trunc(leadingDouble(seconds, server.profile) * 1e6)
  // nanosleep() refuses a negative time, which is also what a double past a
  // `long long` turns into.
  if (micros > 0 && micros < 2 ** 63) {
    await stall(micros / 1000, server)
  }
  return ok()
}

function stall(ms: number, server: RedisServerState): Promise<void> {
  const end = performance.now() + ms
  return new Promise(resolve => {
    let timer: ReturnType<typeof setTimeout> | undefined
    const forget = server.onClose(() => {
      clearTimeout(timer)
      resolve()
    })
    const wait = () => {
      const left = end - performance.now()
      if (left > 0) {
        timer = setTimeout(wait, Math.min(Math.ceil(left), MAX_TIMER_DELAY_MS))
        return
      }
      forget()
      resolve()
    }
    wait()
  })
}

/**
 * The number `text` starts with, 0 without one, as C `strtod` reads it, or
 * fast_float (`double.fast-float`), which knows neither leading whitespace nor
 * hex floats. Infinity and NaN count as 0: neither makes the server sleep.
 */
function leadingDouble(text: Buffer, profile: CompatibilityProfile): number {
  let input = text.toString('latin1')
  if (!profile.has('double.fast-float')) {
    input = input.replace(/^[ \t\n\v\f\r]+/, '')
    const hex =
      /^[+-]?0x(?:[\da-f]+\.?[\da-f]*|\.[\da-f]+)(?:p[+-]?\d+)?/i.exec(input)
    if (hex) return scanDoubleToken(hex[0], true)?.value ?? 0
  }
  const decimal = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?/i.exec(input)
  return decimal ? Number(decimal[0]) : 0
}

/**
 * DEBUG RELOAD [NOSAVE] [NOFLUSH] [MERGE]: save the dataset, empty the server
 * and load the file back. The flush touches watched and tracked keys as
 * FLUSHALL's does; the load announces nothing, and neither is replicated.
 */
function reload(
  options: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  const given = new Set(
    options.map(option => asciiUpperCase(option.toString('latin1'))),
  )
  for (const option of given) {
    if (option !== 'MERGE' && option !== 'NOFLUSH' && option !== 'NOSAVE') {
      throw new RedisCommandError(
        'DEBUG RELOAD only supports the MERGE, NOFLUSH and NOSAVE options.',
      )
    }
  }

  const { server } = ctx
  const limits = configuredEncodingLimits(server)
  if (!given.has('NOSAVE')) {
    server.rdbFile = saveRdbFile(
      server,
      limits,
      configuredMaxMemory(server).policy,
    )
  }
  if (!given.has('NOFLUSH')) {
    server.clientTracking.coalesceFlush(ctx.session, false, () => {
      for (const database of server.databases) database.unpropagated().flush()
    })
    server.functionRegistry.clear()
  }
  if (
    !server.rdbFile ||
    !loadRdbFile(server, server.rdbFile, limits, given.has('MERGE'))
  ) {
    throw new RedisCommandError(
      server.profile.has('debug.reload-error-check-logs')
        ? 'Error trying to load the RDB dump, check server logs.'
        : 'Error trying to load the RDB dump',
    )
  }
  return ok()
}

/**
 * DEBUG OBJECT key [FAST]. The key is looked up in the raw keyspace: no access
 * to it, and one past its deadline is still there until something removes it.
 */
function describeObject(
  key: Buffer,
  option: Buffer | undefined,
  ctx: RedisExecutionContext,
): RedisResult {
  const { server } = ctx
  const { profile } = server
  const entry = ctx.db.storedEntry(key)
  if (!entry) throw errors.noSuchKey()

  const { value } = entry
  const fast =
    option !== undefined && asciiUpperCase(option.toString('latin1')) === 'FAST'
  const encoding = encodingName(value, profile)
  const format = rdbFormatFor(profile)
  const limits = configuredEncodingLimits(server)
  const access = accessFields(
    entry.access,
    configuredMaxMemory(server).policy.endsWith('-lfu'),
  )

  const fields = [
    `Value at:${objectAddress(value)}`,
    `refcount:${referenceCount(value, ctx)}`,
    `encoding:${encoding}`,
  ]
  if (!fast) {
    // rdbSavedObjectLen() leaves out the type byte.
    const length = serializeValue(value, format, limits).length - 1
    fields.push(`serializedlength:${length}`)
  }
  fields.push(`lru:${access.lru}`, `lru_seconds_idle:${access.idle}`)
  if (profile.has('debug.object-fast')) {
    fields.push(
      `lfu_freq:${access.frequency}`,
      `lfu_access_time_minutes:${access.lru >> 8}`,
    )
  }
  if (value.type === 'list' && encoding === 'quicklist') {
    fields.push(...quicklistFields(value, fast, server))
  }
  return RedisResult.create(RedisValue.simpleString(fields.join(' ')))
}

function quicklistFields(
  list: StoredView<RedisListData>,
  fast: boolean,
  server: RedisServerState,
): string[] {
  const format = rdbFormatFor(server.profile)
  const limits = configuredEncodingLimits(server)
  const nodes = list.nodes ?? quicklistNodeSizes(list.values, format, limits)
  const average = twoDecimals(list.values.length / nodes.length)
  const packed = format.listpacks ? 'listpack' : 'ziplist'
  const fields = [
    `ql_nodes:${nodes.length}`,
    `ql_avg_node:${average}`,
    `ql_${packed}_max:${limits.listMaxListpackSize}`,
    // There is no `list-compress-depth` here.
    'ql_compressed:0',
  ]
  if (!fast) {
    const size = nodes.reduce((sum, node) => sum + node.bytes, 0)
    fields.push(`ql_uncompressed_size:${size}`)
  }
  return fields
}

/** C's `%.2f`: a value halfway between two goes to the even one. */
function twoDecimals(value: number): string {
  const halfway = (value * 8) % 2 === 1
  if (!halfway) return value.toFixed(2)
  const below = Math.floor(value * 100)
  return ((below % 2 === 0 ? below : below + 1) / 100).toFixed(2)
}

/**
 * An object's 24-bit `lru` field and its two readings, the one the policy
 * does not use included: seconds since the last access, or its minute above
 * an 8-bit access counter (`estimateObjectIdleTime()`, `LFUDecrAndReturn()`).
 */
function accessFields(
  access: KeyAccess,
  countsFrequency: boolean,
  now = Date.now(),
): { lru: number; idle: number; frequency: number } {
  const lru = countsFrequency
    ? ((Math.floor(access.at / 60_000) & 0xffff) << 8) | access.frequency
    : Math.floor(access.at / 1000) & 0xffffff

  const second = Math.floor(now / 1000) & 0xffffff
  const idle = second >= lru ? second - lru : second + (0xffffff - lru)

  const minute = Math.floor(now / 60_000) & 0xffff
  const accessed = lru >> 8
  const minutes =
    minute >= accessed ? minute - accessed : 0xffff - accessed + minute
  return { lru, idle, frequency: Math.max(0, (lru & 0xff) - minutes) }
}

const addresses = new WeakMap<object, string>()
let nextAddress = 0x7f0000000000

/** A made-up pointer, the same for as long as the value object lives. */
function objectAddress(value: object): string {
  let address = addresses.get(value)
  if (address === undefined) {
    address = `0x${nextAddress.toString(16)}`
    nextAddress += 16
    addresses.set(value, address)
  }
  return address
}

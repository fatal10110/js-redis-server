import { asciiLowerCase } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import type { CompatibilityProfile } from '../core/compatibility/profile'
import type { RedisExecutionContext } from '../core/redis-context'
import { errors } from '../core/redis-error'
import type { RedisResult } from '../core/redis-result'
import type { RedisDataValue, StoredView } from '../state'
import { hashEncoding } from '../state/hash-encoding'
import { accessFrequency, idleSeconds } from '../state/key-access'
import { listEncoding } from '../state/list-encoding'
import { setEncoding } from '../state/set-encoding'
import { isSharedInteger, stringEncoding } from '../state/string-encoding'
import { zsetEncoding } from '../state/zset-encoding'
import { configuredMaxMemory } from './config'
import { objectHelpLines } from './container-help'
import {
  bulk,
  helpReply,
  integer,
  subcommandArityError,
  unknownSubcommandError,
} from './helpers'
import {
  commandSubcommandInfo,
  keyedContainerIntrospection,
} from './introspection'

/** `OBJ_SHARED_REFCOUNT` (INT_MAX): the count of a shared object. */
const SHARED_REFCOUNT = 2147483647

type Value = StoredView<RedisDataValue>

/** What a subcommand replies for `key`, which exists and holds `value`. */
type Inspect = (
  value: Value,
  key: Buffer,
  ctx: RedisExecutionContext,
) => RedisResult

const INSPECT = new Map<string, Inspect>([
  [
    'encoding',
    (value, _key, ctx) =>
      bulk(Buffer.from(encodingName(value, ctx.server.profile))),
  ],
  ['refcount', (value, _key, ctx) => integer(referenceCount(value, ctx))],
  [
    'idletime',
    (_value, key, ctx) => {
      if (tracksFrequency(ctx)) throw errors.lfuPolicySelected()
      const access = ctx.db.getAccess(key)
      return integer(access ? idleSeconds(access, ctx.server.clock.now()) : 0)
    },
  ],
  [
    'freq',
    (_value, key, ctx) => {
      if (!tracksFrequency(ctx)) throw errors.lfuPolicyNotSelected()
      const access = ctx.db.getAccess(key)
      return integer(
        access ? accessFrequency(access, ctx.server.clock.now()) : 0,
      )
    },
  ],
])

/** `strEncoding()`: 6.2 has ziplists where later versions have listpacks. */
export function encodingName(
  value: Value,
  profile: CompatibilityProfile,
): string {
  const encoding = encodingOf(value)
  return encoding === 'listpack' && !profile.has('rdb.version-10')
    ? 'ziplist'
    : encoding
}

function encodingOf(value: Value): string {
  switch (value.type) {
    case 'string':
      return stringEncoding(value)
    case 'list':
      return listEncoding(value)
    case 'hash':
      return hashEncoding(value)
    case 'set':
      return setEncoding(value)
    case 'zset':
      return zsetEncoding(value)
    case 'stream':
      return 'stream'
    case 'vectorset':
      return 'raw'
  }
}

/**
 * How many references the value has: the keyspace's, and inside EXEC the one of
 * the queue to an argument a command stored.
 */
export function referenceCount(
  value: Value,
  ctx: RedisExecutionContext,
): number {
  if (isShared(value, ctx)) return SHARED_REFCOUNT
  const { runningTransaction } = ctx.session
  const held =
    runningTransaction !== undefined &&
    value.type === 'string' &&
    value.heldBy?.transaction === runningTransaction
  return held ? 2 : 1
}

/**
 * Whether the value is a shared integer object. There are none while an LRU or
 * LFU policy may evict keys, which needs access data of their own, nor where
 * the object holds its key.
 */
function isShared(value: Value, ctx: RedisExecutionContext): boolean {
  if (ctx.server.profile.has('object.embedded-key')) return false
  const { maxMemory, policy } = configuredMaxMemory(ctx.server)
  if (maxMemory !== 0n && /-l[rf]u$/.test(policy)) return false
  return value.type === 'string' && isSharedInteger(value)
}

function tracksFrequency(ctx: RedisExecutionContext): boolean {
  return configuredMaxMemory(ctx.server).policy.endsWith('-lfu')
}

type ObjectArgs = { subcommand: Buffer; args: readonly Buffer[] }

const introspection = keyedContainerIntrospection([
  commandSubcommandInfo('object|encoding', 3),
  commandSubcommandInfo('object|freq', 3),
  commandSubcommandInfo('object|help', 2),
  commandSubcommandInfo('object|idletime', 3),
  commandSubcommandInfo('object|refcount', 3),
])

/** What the subcommand reads of a value; undefined for HELP. */
function checkedInspect(
  { subcommand, args }: ObjectArgs,
  { server: { profile } }: RedisExecutionContext,
): Inspect | undefined {
  const help = isHelp(subcommand)
  // latin1 keeps one code unit per byte: `FREQ` and a KELVIN SIGN is no name.
  const inspect = INSPECT.get(asciiLowerCase(subcommand.toString('latin1')))
  if (!help && !inspect) {
    throw unknownSubcommandError('OBJECT', subcommand, profile)
  }
  if (args.length !== (help ? 0 : 1)) {
    throw subcommandArityError('OBJECT', subcommand, profile)
  }
  return inspect
}

/**
 * OBJECT ENCODING | REFCOUNT | IDLETIME | FREQ key, OBJECT HELP (#117, #595).
 * A missing key is a null reply whatever the subcommand, checked before the
 * eviction policy IDLETIME and FREQ depend on (object.c objectCommand()).
 */
export const objectCommand = defineCommand({
  name: 'object',
  noTouch: true,
  schema: t.object({
    subcommand: t.bulk(),
    args: t.variadic(t.bulk()),
  }),
  flags: ['readonly'],
  introspection,
  keys: ({ subcommand, args }) =>
    isHelp(subcommand) && args.length === 0 ? [] : args.slice(0, 1),
  checkBeforeLookup: checkedInspect,
  execute: ({ subcommand, args }, ctx) => {
    const inspect = checkedInspect({ subcommand, args }, ctx)
    if (!inspect) return helpReply(objectHelpLines(), ctx.server.profile)

    const value = ctx.db.read(args[0])
    return value ? inspect(value, args[0], ctx) : bulk(null)
  },
})

function isHelp(subcommand: Buffer): boolean {
  return asciiLowerCase(subcommand.toString('latin1')) === 'help'
}

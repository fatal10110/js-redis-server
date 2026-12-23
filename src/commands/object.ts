import { asciiLowerCase } from '../core/ascii-case'
import {
  defineCommand,
  type CommandDocumentation,
  type CommandIntrospection,
} from '../core/command-definition'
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
import { commandKeyArgument, commandKeySpec } from './introspection'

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
      return integer(access ? idleSeconds(access) : 0)
    },
  ],
  [
    'freq',
    (_value, key, ctx) => {
      if (!tracksFrequency(ctx)) throw errors.lfuPolicyNotSelected()
      const access = ctx.db.getAccess(key)
      return integer(access ? accessFrequency(access) : 0)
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
  }
}

export function referenceCount(
  value: Value,
  ctx: RedisExecutionContext,
): number {
  return isShared(value, ctx) ? SHARED_REFCOUNT : 1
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

type Summaries = { before72: string; from72: string }

function documented(
  summaries: Summaries,
  docs: Omit<CommandDocumentation, 'summary' | 'group'>,
): Pick<CommandIntrospection, 'docs' | 'forProfile'> {
  const build = (summary: string) => ({ summary, group: 'generic', ...docs })
  return {
    docs: build(summaries.from72),
    forProfile: profile =>
      profile.has('docs.summary-7.2-wording')
        ? undefined
        : { docs: build(summaries.before72) },
  }
}

function keySubcommand(
  name: string,
  since: string,
  summaries: Summaries,
): CommandIntrospection {
  return {
    name: `object|${name}`,
    arity: 3,
    ...documented(summaries, {
      since,
      complexity: 'O(1)',
      arguments: [commandKeyArgument('key', 0)],
    }),
  }
}

const container = documented(
  {
    before72: 'A container for object introspection commands',
    from72: 'A container for object introspection commands.',
  },
  { since: '2.2.3', complexity: 'Depends on subcommand.' },
)

const introspection: CommandIntrospection = {
  docs: container.docs,
  forProfile: profile =>
    profile.has('error.unknown-subcommand-dispatch-timing')
      ? container.forProfile?.(profile)
      : // 6.2 has no subcommand entries: OBJECT itself names the key.
        {
          ...container.forProfile?.(profile),
          keySpecs: [commandKeySpec(2, 0, 1, [])],
        },
  subcommands: [
    keySubcommand('encoding', '2.2.3', {
      before72: 'Inspect the internal encoding of a Redis object',
      from72: 'Returns the internal encoding of a Redis object.',
    }),
    keySubcommand('freq', '4.0.0', {
      before72:
        'Get the logarithmic access frequency counter of a Redis object',
      from72:
        'Returns the logarithmic access frequency counter of a Redis object.',
    }),
    {
      name: 'object|help',
      arity: 2,
      ...documented(
        {
          before72: 'Show helpful text about the different subcommands',
          from72: 'Returns helpful text about the different subcommands.',
        },
        { since: '6.2.0', complexity: 'O(1)' },
      ),
    },
    keySubcommand('idletime', '2.2.3', {
      before72: 'Get the time since a Redis object was last accessed',
      from72: 'Returns the time since the last access to a Redis object.',
    }),
    keySubcommand('refcount', '2.2.3', {
      before72: 'Get the number of references to the value of the key',
      from72: 'Returns the reference count of a value of a key.',
    }),
  ],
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
  execute: ({ subcommand, args }, ctx) => {
    const { profile } = ctx.server
    if (isHelp(subcommand)) {
      if (args.length > 0) {
        throw subcommandArityError('OBJECT', subcommand, profile)
      }
      return helpReply(objectHelpLines(), profile)
    }

    // latin1 keeps one code unit per byte: `FREQ` and a KELVIN SIGN is no name.
    const inspect = INSPECT.get(asciiLowerCase(subcommand.toString('latin1')))
    if (!inspect) throw unknownSubcommandError('OBJECT', subcommand, profile)
    if (args.length !== 1) {
      throw subcommandArityError('OBJECT', subcommand, profile)
    }

    const value = ctx.db.read(args[0])
    return value ? inspect(value, args[0], ctx) : bulk(null)
  },
})

function isHelp(subcommand: Buffer): boolean {
  return asciiLowerCase(subcommand.toString('latin1')) === 'help'
}

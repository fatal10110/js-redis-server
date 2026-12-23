import { createRedisCommandRegistry } from '../../src/commands'
import type { CommandDocumentationArgument } from '../../src/core/command-definition'
import {
  resolveCompatibilityProfile,
  type CompatibilityProfile,
} from '../../src/core/compatibility'
import { commandDocsEntry } from '../../src/core/compatibility/command-docs'
import type { Case, Step } from './case'
import { exclusionFor } from './exclusions'
import { Random } from './random'

/**
 * Cases drawn from the argument grammar `COMMAND DOCS` gives for each command:
 * random options in random combinations, values from pools of edge cases, keys
 * of the right type, of another type and missing ones.
 */

const COMMANDS_PER_CASE = 12

/** The keyspace every generated case starts from. */
export const SEED_COMMANDS: readonly string[][] = [
  ['SET', 'str', 'hello world'],
  ['SET', 'num', '10'],
  ['SET', 'float', '1.5', 'EX', '1000'],
  ['SETBIT', 'bits', '7', '1'],
  ['RPUSH', 'list', 'a', 'b', 'c', 'a', '1'],
  ['RPUSH', 'nums', '3', '1', '2'],
  ['SADD', 'set', 'a', 'b', 'c'],
  ['SADD', 'ints', '1', '2', '3'],
  ['ZADD', 'zset', '1', 'a', '2', 'b', '2', 'c', '3.5', 'd'],
  ['ZADD', 'lex', '0', 'a', '0', 'b', '0', 'c'],
  ['HSET', 'hash', 'a', '1', 'b', 'x', 'c', '1.5'],
  ['XADD', 'stream', '1-1', 'a', '1'],
  ['XADD', 'stream', '2-0', 'b', '2'],
  ['XADD', 'stream', '5-0', 'c', '3'],
  ['XGROUP', 'CREATE', 'stream', 'g', '0'],
  ['XREADGROUP', 'GROUP', 'g', 'c1', 'COUNT', '2', 'STREAMS', 'stream', '>'],
  ['PFADD', 'hll', 'a', 'b', 'c'],
  [
    'GEOADD',
    'geo',
    '13.361389',
    '38.115556',
    'a',
    '15.087269',
    '37.502669',
    'b',
  ],
  ['SET', 'w_1', '3'],
  ['SET', 'w_2', '1'],
]

const KEYS: Readonly<Record<string, readonly string[]>> = {
  string: ['str', 'num', 'float'],
  bitmap: ['bits', 'str'],
  list: ['list', 'nums'],
  set: ['set', 'ints'],
  'sorted-set': ['zset', 'lex', 'geo'],
  hash: ['hash'],
  stream: ['stream'],
  hyperloglog: ['hll'],
  geo: ['geo'],
}
const ALL_KEYS = [...new Set(Object.values(KEYS).flat())]
const MISSING_KEYS = ['none', 'none2']

const INTEGERS = [
  ...['0', '1', '2', '3', '10', '-1', '-2', '-3', '-100', '100'],
  ...['9223372036854775807', '-9223372036854775808', '-9223372036854775807'],
  ...['9223372036854775808', '4294967296', '2147483648'],
  ...['', 'abc', '1.5', ' 1', '+1', '01', '-0', '1e3'],
]
const DOUBLES = [
  ...['0', '1', '1.5', '-1.5', '3.0', '-0', '0.1', '1e3', '1e-7', '1e17'],
  ...['17179869184.5', '1e308', 'inf', '-inf', '+inf', 'nan', '', 'abc'],
  ...[' 1', '0x10', '3.14159265358979'],
]
const WORDS = ['a', 'b', 'c', 'd', '1', '2', 'new', '', '1.5', 'A', 'a\x00\xff']
const STREAM_IDS = [
  ...['0', '0-0', '0-1', '1-1', '2-0', '2', '5-0', '6-0', '10', '7-*', 'abc'],
  ...['18446744073709551615-18446744073709551615', '18446744073709551615'],
  ...['', '1-', '-1'],
]
const RANGE_IDS = [...STREAM_IDS, '-', '+', '(1-1', '(2', '(abc', '-', '+']
const SCORE_BOUNDS = [
  ...['0', '1', '2', '3', '(1', '(2', '(3.5', '-inf', '+inf', '(-inf', 'inf'],
  ...['nan', 'abc', '', '1.5'],
]
const LEX_BOUNDS = ['-', '+', '[a', '[b', '(a', '(b', '[', '(', 'a', '', '[c']
/** Whole seconds, so that a mask can round the time that passed away. */
const MILLISECONDS = [
  ...['100000', '100000', '5000000', '0', '-1', 'abc', '1.5'],
  ...['9223372036854775807', '-9223372036854775808'],
]
const SECONDS = [
  ...['100', '100', '5000', '0', '-1', 'abc', '1.5'],
  ...['9223372036854775807', '9223372036854775', '9223372036854776'],
]
const UNIX_SECONDS = [
  '4102444800',
  '4102444801',
  '1',
  '0',
  '-1',
  'abc',
  ...SECONDS.slice(-3),
]
const UNIX_MILLISECONDS = [
  ...['4102444800000', '4102444801000', '1', '0', '-1', 'abc'],
  '9223372036854775807',
]

/** Pools by argument name, or by `<command>.<name>`, before those by type. */
const POOLS: Readonly<Record<string, readonly string[]>> = {
  seconds: SECONDS,
  milliseconds: MILLISECONDS,
  'xread.milliseconds': ['1', '1', '-1', 'abc', '1.5'],
  'xreadgroup.milliseconds': ['1', '1', '-1', 'abc', '1.5'],
  'unix-time-seconds': UNIX_SECONDS,
  'unix-time-milliseconds': UNIX_MILLISECONDS,
  // Never 0: it blocks for good.
  timeout: ['0.01', '0.001', '-1', 'abc', ''],
  cursor: ['0', '0', '0', 'abc', '-1', ''],
  'scan.count': ['1000', '1000', '0', '-1', 'abc'],
  'sscan.count': ['1000', '1000', '0', '-1', 'abc'],
  // At most 512 MB is allowed; just below, the server would allocate it.
  'setrange.offset': ['0', '1', '5', '20', '-1', 'abc', '536870912'],
  'setbit.offset': ['0', '1', '7', '8', '100', '-1', 'abc', '4294967296'],
  'getbit.offset': ['0', '1', '7', '8', '100', '-1', 'abc', '4294967296'],
  'bitfield.offset': ['0', '1', '7', '#0', '#1', '-1', 'abc', '4294967296'],
  'bitfield_ro.offset': ['0', '1', '7', '#0', '#1', '-1', 'abc', '4294967296'],
  'setbit.value': ['0', '1', '1', '2', '-1', 'abc'],
  bit: ['0', '1', '0', '1', '2', '-1', 'abc'],
  // No sum so long that the hash is converted, and loses its order.
  'hincrbyfloat.increment': DOUBLES.filter(it => !/^1e(17|308)$/.test(it)),
  encoding: ['u8', 'i8', 'i5', 'u63', 'i64', 'u64', 'i65', 'u0', 'x8', 'i16'],
  pattern: ['*', '*', 'a*', '?', '[a-c]', '[^a]', 'nomatch', '\\*', '', 'h?ll'],
  'by-pattern': ['w_*', 'w_*', 'hash->*', 'nosort'],
  'get-pattern': ['#', 'w_*', 'hash->a', 'none_*'],
  'scan.type': ['string', 'zset', 'list', 'nope', 'STREAM'],
  group: ['g', 'g', 'g', 'nogroup', ''],
  consumer: ['c1', 'c2', 'c1'],
  id: STREAM_IDS,
  lastid: STREAM_IDS,
  'last-id': STREAM_IDS,
  'max-deleted-id': STREAM_IDS,
  'xrange.start': RANGE_IDS,
  'xrange.end': RANGE_IDS,
  'xrevrange.start': RANGE_IDS,
  'xrevrange.end': RANGE_IDS,
  'xpending.start': RANGE_IDS,
  'xpending.end': RANGE_IDS,
  'xautoclaim.start': RANGE_IDS,
  // Either far below or far above the age of a pending entry.
  'min-idle-time': ['0', '0', '100000000', '-1', 'abc'],
  ms: ['0', '1000', 'abc'],
  threshold: ['0', '1', '2', '2-0', '-1', 'abc', '10'],
  'serialized-value': ['', 'abc', '\x00\x01a\x0b\x00aaaaaaaa'],
  'zrange.start': ['0', '1', '-2', ...SCORE_BOUNDS, ...LEX_BOUNDS],
  'zrange.stop': ['-1', '2', '10', ...SCORE_BOUNDS, ...LEX_BOUNDS],
  'zrangestore.min': ['0', '1', '-2', ...SCORE_BOUNDS, ...LEX_BOUNDS],
  'zrangestore.max': ['-1', '2', '10', ...SCORE_BOUNDS, ...LEX_BOUNDS],
  longitude: ['13.361389', '15.087269', '13.5', '0', '181', 'abc'],
  latitude: ['38.115556', '37.502669', '38', '0', '-90', 'abc'],
  radius: ['200', '100', '1', '0', '-1', 'abc'],
  width: ['400', '100', '0', '-1', 'abc'],
  height: ['400', '100', '0', '-1', 'abc'],
  value: ['v', '10', '1.5', '', 'hello', '-1', 'a\r\nb'],
}

function pool(command: string, argument: CommandDocumentationArgument) {
  const { name, type } = argument
  const named = POOLS[`${command}.${name}`] ?? POOLS[name]
  if (named && !(type === 'integer' && name === 'value')) return named
  if (type === 'integer') return INTEGERS
  if (type === 'double') {
    return name === 'min' || name === 'max' ? SCORE_BOUNDS : DOUBLES
  }
  if (name === 'min' || name === 'max') return LEX_BOUNDS
  return WORDS
}

class Grammar {
  /** Where the count of the arguments after `numkeys` and the like goes. */
  private countAt: number | undefined

  constructor(
    private readonly random: Random,
    private readonly command: string,
    private readonly group: string,
  ) {}

  expand(args: readonly CommandDocumentationArgument[]): string[] {
    const out: string[] = []
    for (const argument of args) this.argument(argument, out)
    return out
  }

  private argument(argument: CommandDocumentationArgument, out: string[]) {
    const flags = argument.flags ?? []
    if (flags.includes('optional') && !this.random.chance(0.35)) return
    const repeats = flags.includes('multiple') ? this.random.int(1, 3) : 1
    for (let i = 0; i < repeats; i++) {
      if (
        argument.token !== undefined &&
        (i === 0 || flags.includes('multiple_token'))
      ) {
        out.push(this.spelled(argument.token))
      }
      this.value(argument, out)
    }
    if (flags.includes('multiple') && this.countAt !== undefined) {
      if (this.random.chance(0.9)) out[this.countAt] = String(repeats)
      this.countAt = undefined
    }
  }

  private value(argument: CommandDocumentationArgument, out: string[]) {
    const children = argument.arguments ?? []
    switch (argument.type) {
      case 'pure-token':
        return
      case 'oneof': {
        this.argument(this.random.pick(children), out)
        // Two options that exclude each other.
        if (this.random.chance(0.08)) {
          this.argument(this.random.pick(children), out)
        }
        return
      }
      case 'block':
        for (const child of children) this.argument(child, out)
        return
      case 'key':
        out.push(this.key())
        return
      default:
        if (/^num(keys|fields)$/.test(argument.name)) this.countAt = out.length
        out.push(this.random.pick(pool(this.command, argument)))
    }
  }

  private key(): string {
    const matching = KEYS[this.group] ?? ALL_KEYS
    const roll = this.random.next()
    if (roll < 0.72) return this.random.pick(matching)
    return this.random.pick(roll < 0.9 ? MISSING_KEYS : ALL_KEYS)
  }

  private spelled(text: string): string {
    return this.random.chance(0.1) ? text.toLowerCase() : text
  }
}

const GROUPS = new Set([
  ...['string', 'list', 'set', 'sorted-set', 'hash', 'stream', 'generic'],
  ...['hyperloglog', 'bitmap', 'geo'],
])

/** Commands of those groups that generated cases leave out. */
const LEFT_OUT: Readonly<Record<string, string>> = {
  WAIT: 'waits for replicas',
  WAITAOF: 'waits for replicas',
  MIGRATE: 'needs a second server',
  SPOP: 'removes random members; a scenario covers it',
  DUMP: 'its bytes hold hash orders',
  RANDOMKEY: 'expires the keys it happens to meet; a scenario covers it',
  // Valkey 9.0.0 answers a key of another type with an array header and then
  // an error. From a script, every later script fails until a restart.
  HPERSIST: 'breaks Valkey 9.0.0; the keyspace-event table covers it',
  PFDEBUG: 'internal',
  PFSELFTEST: 'internal and slow',
}

const SUBCOMMANDS = [
  'object|encoding',
  'object|refcount',
  'xgroup|create',
  'xgroup|createconsumer',
  'xgroup|delconsumer',
  'xgroup|destroy',
  'xgroup|setid',
  'xinfo|consumers',
  'xinfo|groups',
  'xinfo|stream',
]

export type Template = {
  /** Uppercase, a container with its subcommand. */
  name: string
  group: string
  args: readonly CommandDocumentationArgument[]
}

/**
 * The commands generated for `profile`, with their grammar; those of the same
 * groups that generated cases leave out as well when `all` is set.
 */
export function templates(
  profile: CompatibilityProfile,
  all = false,
): Template[] {
  // Redis 6.2 has no COMMAND DOCS: options newer than it fail there, on both.
  const docs = profile.has('command.docs')
    ? profile
    : resolveCompatibilityProfile('redis-7.0')
  const containers = new Set(SUBCOMMANDS.map(name => name.split('|')[0]))
  const names = createRedisCommandRegistry([], profile)
    .getAll()
    .map(({ name }) => name)
    .filter(name => !containers.has(name))
  // Sorted: moving a command in the registry must not draw other cases.
  return [...names, ...SUBCOMMANDS].sort().flatMap(entry => {
    const name = entry.replaceAll('|', ' ').toUpperCase()
    const found = commandDocsEntry(entry, docs)
    if (!found || !GROUPS.has(found.group)) return []
    if (name in LEFT_OUT && !all) return []
    return [{ name, group: found.group, args: found.arguments ?? [] }]
  })
}

export function generateCommand(
  random: Random,
  template: Template,
  profile: CompatibilityProfile,
): string[] {
  for (;;) {
    const args = [
      ...template.name.split(' '),
      ...new Grammar(
        random,
        template.name.toLowerCase().replaceAll(' ', '|'),
        template.group,
      ).expand(template.args),
    ]
    if (random.chance(0.03)) args.pop()
    if (random.chance(0.03)) args.push(random.pick(WORDS))
    if (args.length > 0 && !exclusionFor(args, profile)) return args
  }
}

export const WRAPS = ['plain', 'multi', 'script'] as const
export type Wrap = (typeof WRAPS)[number]

/** Runs the command it is given and returns its reply or its error. */
export const CALL_SCRIPT = 'return redis.pcall(unpack(ARGV))'

function wrapped(commands: string[][], wrap: Wrap): string[][] {
  switch (wrap) {
    case 'plain':
      return commands
    case 'multi': {
      const half = Math.ceil(commands.length / 2)
      return [commands.slice(0, half), commands.slice(half)].flatMap(part => [
        ['MULTI'],
        ...part,
        ['EXEC'],
      ])
    }
    case 'script':
      return commands.map(command => ['EVAL', CALL_SCRIPT, '0', ...command])
  }
}

/**
 * Case `index` of `seed`: the same for the same profile, whichever others run.
 * The first cases walk through every template, so each is reached.
 */
export function generateCase(
  profile: CompatibilityProfile,
  seed: number,
  index: number,
  all = templates(profile),
): Case {
  const random = new Random(Math.imul(seed + 1, 0x9e3779b1) ^ (index * 7919))
  const commands = Array.from({ length: COMMANDS_PER_CASE }, (_, i) =>
    generateCommand(
      random,
      i < COMMANDS_PER_CASE / 2
        ? all[(index * (COMMANDS_PER_CASE / 2) + i) % all.length]
        : random.pick(all),
      profile,
    ),
  )
  // Independent of each other, and of the walk through the templates.
  const resp = random.chance(0.5) ? 2 : 3
  const wrap = random.pick(WRAPS)
  const step = (args: string[]): Step => ({ args })
  return {
    name: `generated-${index} (${wrap})`,
    resp,
    events: true,
    steps: [
      ...SEED_COMMANDS.map(args => step([...args])),
      ...wrapped(commands, wrap).map(step),
    ],
  }
}

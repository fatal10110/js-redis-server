import { asciiLowerCase, equalsAscii } from '../core/ascii-case'
import {
  defineCommand,
  type CommandDocumentation,
  type CommandIntrospection,
} from '../core/command-definition'
import { t } from '../core/command-schema'
import type { RedisExecutionContext } from '../core/redis-context'
import { errors } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import type { RedisDatabase, RedisDataValue, StoredView } from '../state'
import type { RedisStringData } from '../state/data-types'
import { hashEncoding } from '../state/hash-encoding'
import { setEncoding } from '../state/set-encoding'
import { stringEncoding } from '../state/string-encoding'
import { zsetEncoding } from '../state/zset-encoding'
import { memoryHelpLines } from './container-help'
import {
  bulk,
  helpReply,
  integer,
  ok,
  parseClampedInt64Token,
  subcommandArityError,
  unknownSubcommandError,
} from './helpers'
import { commandKeyArgument } from './introspection'

// Sizes. There is no allocator to ask, so these are estimates: what
// `objectComputeSize()` (redis@7.2.4 object.c:1002) counts, from the lengths of
// the stored bytes and the sizes of the 64-bit C structs. One model for every
// profile.

/** `OBJ_COMPUTE_SIZE_DEF_SAMPLES`. */
const DEFAULT_SAMPLES = 5
const OBJECT_BYTES = 16
const DICT_ENTRY_BYTES = 24
const DICT_BYTES = 56
const LISTPACK_HEADER_BYTES = 7
/** A listpack entry's encoding and back length, for a short element. */
const LISTPACK_ENTRY_BYTES = 2
/** A score or half a stream ID. */
const NUMBER_BYTES = 8
const STREAM_GROUP_BYTES = 64
const STREAM_CONSUMER_BYTES = 48
const STREAM_PENDING_BYTES = 40

/** What an idle server uses (redis-server 7.2.4). */
const STARTUP_BYTES = 865_864
const PAGE_BYTES = 4096

/** The jemalloc size class of an allocation: four per power of two. */
function allocated(bytes: number): number {
  const step = bytes <= 64 ? 8 : 2 ** (Math.ceil(Math.log2(bytes)) - 3)
  return Math.ceil(bytes / step) * step
}

/** A string allocated on its own: its header, the bytes and a NUL. */
function sdsBytes(length: number): number {
  const header = length < 32 ? 1 : length < 256 ? 3 : length < 65_536 ? 5 : 9
  return allocated(header + length + 1)
}

function hashtableSlots(entries: number): number {
  return entries === 0 ? 0 : Math.max(4, 2 ** Math.ceil(Math.log2(entries)))
}

/**
 * The size of `count` items, from the average of the first `samples`.
 * `lengths` gives the byte length of each part of an item. In a hashtable (or
 * skiplist) every part is an allocation of its own; otherwise they are packed.
 */
function collectionBytes<T>(
  items: Iterable<T>,
  count: number,
  samples: number,
  hashtable: boolean,
  lengths: (item: T) => number[],
): number {
  let sampled = 0
  let bytes = 0
  for (const item of items) {
    if (sampled === samples) break
    sampled += 1
    if (hashtable) bytes += DICT_ENTRY_BYTES
    for (const length of lengths(item)) {
      bytes += hashtable ? sdsBytes(length) : LISTPACK_ENTRY_BYTES + length
    }
  }
  const content = sampled === 0 ? 0 : Math.trunc((bytes / sampled) * count)
  return hashtable
    ? DICT_BYTES + hashtableSlots(count) * 8 + content
    : LISTPACK_HEADER_BYTES + content
}

function stringBytes(string: StoredView<RedisStringData>): number {
  const { length } = string.value
  switch (stringEncoding(string)) {
    case 'int':
      return OBJECT_BYTES
    case 'embstr':
      return allocated(OBJECT_BYTES + 3 + length + 1)
    case 'raw':
      return OBJECT_BYTES + sdsBytes(length)
  }
}

function valueBytes(
  value: StoredView<RedisDataValue>,
  samples: number,
): number {
  switch (value.type) {
    case 'string':
      return stringBytes(value)
    case 'list':
      return (
        OBJECT_BYTES +
        collectionBytes(
          value.values,
          value.values.length,
          samples,
          false,
          element => [element.length],
        )
      )
    case 'set':
      return (
        OBJECT_BYTES +
        collectionBytes(
          value.members.values(),
          value.members.size,
          samples,
          setEncoding(value) === 'hashtable',
          member => [member.length],
        )
      )
    case 'zset':
      return (
        OBJECT_BYTES +
        collectionBytes(
          value.members.values(),
          value.members.size,
          samples,
          zsetEncoding(value) === 'skiplist',
          ({ member }) => [member.length, NUMBER_BYTES],
        )
      )
    case 'hash':
      return (
        OBJECT_BYTES +
        collectionBytes(
          value.fields.values(),
          value.fields.size,
          samples,
          hashEncoding(value) === 'hashtable',
          field => [field.field.length, field.value.length],
        )
      )
    case 'stream': {
      let bytes =
        OBJECT_BYTES +
        collectionBytes(
          value.entries,
          value.entries.length,
          samples,
          false,
          entry => [
            NUMBER_BYTES,
            NUMBER_BYTES,
            ...entry.fields.map(part => part.length),
          ],
        )
      for (const group of value.groups.values()) {
        bytes +=
          STREAM_GROUP_BYTES +
          group.consumers.size * STREAM_CONSUMER_BYTES +
          group.pending.size * STREAM_PENDING_BYTES
      }
      return bytes
    }
  }
}

function keyBytes(
  key: Buffer,
  value: StoredView<RedisDataValue>,
  samples: number,
): number {
  return DICT_ENTRY_BYTES + sdsBytes(key.length) + valueBytes(value, samples)
}

type DatabaseUsage = {
  id: number
  keys: number
  /** The buckets of the hashtable of the keys. */
  slotBytes: number
  /** The hashtables of the keys and of their expire times. */
  mainBytes: number
  expiresBytes: number
  /** Everything: the hashtables, the keys and the values. */
  totalBytes: number
}

function databaseUsage(db: RedisDatabase): DatabaseUsage {
  const entries = db.readEntries()
  let expires = 0
  let contentBytes = 0
  for (const { key, value, expiresAt } of entries) {
    if (expiresAt !== undefined) expires += 1
    contentBytes += keyBytes(key, value, DEFAULT_SAMPLES)
  }
  const slotBytes = hashtableSlots(entries.length) * 8
  const expiresBytes = expires * DICT_ENTRY_BYTES + hashtableSlots(expires) * 8
  return {
    id: db.id,
    keys: entries.length,
    slotBytes,
    mainBytes: entries.length * (DICT_ENTRY_BYTES + OBJECT_BYTES) + slotBytes,
    expiresBytes,
    totalBytes: contentBytes + slotBytes + expiresBytes,
  }
}

/** Every database that has keys, in order. */
function databaseUsages(ctx: RedisExecutionContext): DatabaseUsage[] {
  return ctx.server.databases.map(databaseUsage).filter(({ keys }) => keys > 0)
}

function sum(numbers: readonly number[]): number {
  return numbers.reduce((total, number) => total + number, 0)
}

// Subcommands.

type Run = (args: readonly Buffer[], ctx: RedisExecutionContext) => RedisResult

const SUBCOMMANDS = new Map<string, Run>([
  ['usage', usage],
  ['stats', (_args, ctx) => stats(ctx)],
  ['doctor', (_args, ctx) => doctor(ctx)],
  ['malloc-stats', (_args, ctx) => mallocStats(ctx)],
  ['purge', () => ok()],
  [
    'help',
    (_args, { server: { profile } }) =>
      helpReply(memoryHelpLines(profile), profile),
  ],
])

function usage(
  [key, ...options]: readonly Buffer[],
  ctx: RedisExecutionContext,
): RedisResult {
  let samples = DEFAULT_SAMPLES
  for (let i = 0; i < options.length; i += 2) {
    if (!equalsAscii(options[i], 'samples') || i + 1 === options.length) {
      throw errors.syntax()
    }
    samples = parseClampedInt64Token(options[i + 1])
    if (samples < 0) throw errors.syntax()
    if (samples === 0) samples = Infinity
  }

  const value = ctx.db.read(key)
  return value ? integer(keyBytes(key, value, samples)) : bulk(null)
}

const EMPTY_REPORT =
  "Hi Sam, this instance is empty or is using very little memory, my issues detector can't be used in these conditions. Please, leave for your mission on Earth and fill it with some data. The new Sam and I will be back to our programming as soon as I finished rebooting.\n"
const HEALTHY_REPORT =
  "Hi Sam, I can't find any memory issue in your instance. I can only account for what occurs on this base.\n"
/** Below this the doctor has nothing to go by (`getMemoryDoctorReport()`). */
const DOCTOR_MIN_BYTES = 5 * 1024 * 1024

function doctor(ctx: RedisExecutionContext): RedisResult {
  return verbatimText(
    totalAllocated(databaseUsages(ctx)) < DOCTOR_MIN_BYTES
      ? EMPTY_REPORT
      : HEALTHY_REPORT,
  )
}

/** The first and last lines of jemalloc's dump, and its summary. */
function mallocStats(ctx: RedisExecutionContext): RedisResult {
  const total = totalAllocated(databaseUsages(ctx))
  const active = wholePages(total)
  return verbatimText(
    [
      '___ Begin jemalloc statistics ___',
      `Allocated: ${total}, active: ${active}, metadata: 0 (n_thp 0), resident: ${active}, mapped: ${active}, retained: 0`,
      '--- End jemalloc statistics ---',
      '',
    ].join('\n'),
  )
}

function verbatimText(text: string): RedisResult {
  return RedisResult.create(RedisValue.verbatim('txt', Buffer.from(text)))
}

function totalAllocated(databases: readonly DatabaseUsage[]): number {
  return STARTUP_BYTES + sum(databases.map(({ totalBytes }) => totalBytes))
}

function wholePages(bytes: number): number {
  return Math.ceil(bytes / PAGE_BYTES) * PAGE_BYTES
}

type Field = [name: string, value: RedisValue]

const count = (name: string, value: number): Field => [
  name,
  RedisValue.integer(value),
]

/** A percentage or ratio, which the server computes as a C `float`. */
const float = (name: string, value: number): Field => [
  name,
  RedisValue.double(Math.fround(value)),
]

function map(fields: readonly Field[]): RedisValue {
  return RedisValue.map(
    fields.map(([name, value]) => [
      RedisValue.bulkString(Buffer.from(name)),
      value,
    ]),
  )
}

/**
 * The fields, their order and types are the real ones; what this server has
 * no counterpart of (buffers, the replication backlog, ...) is 0, and the peak
 * is what is in use now.
 */
function stats(ctx: RedisExecutionContext): RedisResult {
  const { profile } = ctx.server
  const redis7 = profile.has('memory.stats-redis7-fields')
  const redis74 = profile.has('memory.stats-redis74-fields')
  const redis8 = profile.has('memory.stats-redis8-fields')
  const slotMigration = profile.has('memory.stats-slot-migration-fields')

  const databases = databaseUsages(ctx)
  const keys = sum(databases.map(database => database.keys))
  const total = totalAllocated(databases)
  const net = total - STARTUP_BYTES
  const overhead =
    STARTUP_BYTES +
    sum(
      databases.map(({ mainBytes, expiresBytes }) => mainBytes + expiresBytes),
    )
  const dataset = total - overhead
  const active = wholePages(total)

  return RedisResult.create(
    map([
      count('peak.allocated', total),
      count('total.allocated', total),
      count('startup.allocated', STARTUP_BYTES),
      count('replication.backlog', 0),
      ...(redis8 ? [count('replica.fullsync.buffer', 0)] : []),
      count('clients.slaves', 0),
      count('clients.normal', 0),
      ...(redis7 ? [count('cluster.links', 0)] : []),
      ...(slotMigration
        ? [count('cluster.slot_import', 0), count('cluster.slot_export', 0)]
        : []),
      count('aof.buffer', 0),
      count('lua.caches', 0),
      ...(redis7 ? [count('functions.caches', 0)] : []),
      ...(redis8 ? [count('script.VMs', 0)] : []),
      ...databases.map(({ id, mainBytes, expiresBytes }): Field => [
        `db.${id}`,
        map([
          count('overhead.hashtable.main', mainBytes),
          count('overhead.hashtable.expires', expiresBytes),
          ...(redis7 && !redis74
            ? [count('overhead.hashtable.slot-to-keys', 0)]
            : []),
        ]),
      ]),
      ...(redis74
        ? [
            count(
              'overhead.db.hashtable.lut',
              sum(databases.map(({ slotBytes }) => slotBytes)),
            ),
            count('overhead.db.hashtable.rehashing', 0),
          ]
        : []),
      count('overhead.total', overhead),
      ...(redis74 ? [count('db.dict.rehashing.count', 0)] : []),
      count('keys.count', keys),
      count('keys.bytes-per-key', keys === 0 ? 0 : Math.trunc(net / keys)),
      count('dataset.bytes', dataset),
      float('dataset.percentage', net === 0 ? 0 : (dataset * 100) / net),
      float('peak.percentage', 100),
      count('allocator.allocated', total),
      count('allocator.active', active),
      count('allocator.resident', active),
      ...(redis74 ? [count('allocator.muzzy', 0)] : []),
      float('allocator-fragmentation.ratio', active / total),
      count('allocator-fragmentation.bytes', active - total),
      float('allocator-rss.ratio', 1),
      count('allocator-rss.bytes', 0),
      float('rss-overhead.ratio', 1),
      count('rss-overhead.bytes', 0),
      float('fragmentation', active / total),
      count('fragmentation.bytes', active - total),
    ]),
  )
}

// COMMAND INFO and DOCS.

function documented(
  summaries: { before72: string; from72: string },
  docs: Omit<CommandDocumentation, 'summary' | 'group' | 'since'>,
): Pick<CommandIntrospection, 'docs' | 'forProfile'> {
  const build = (summary: string) => ({
    summary,
    since: '4.0.0',
    group: 'server',
    ...docs,
  })
  return {
    docs: build(summaries.from72),
    forProfile: profile =>
      profile.has('docs.summary-7.2-wording')
        ? undefined
        : { docs: build(summaries.before72) },
  }
}

const ALLOCATOR_COMPLEXITY =
  'Depends on how much memory is allocated, could be slow'

const introspection: CommandIntrospection = {
  ...documented(
    {
      before72: 'A container for memory diagnostics commands',
      from72: 'A container for memory diagnostics commands.',
    },
    { complexity: 'Depends on subcommand.' },
  ),
  subcommands: [
    {
      name: 'memory|doctor',
      arity: 2,
      ...documented(
        {
          before72: 'Outputs memory problems report',
          from72: 'Outputs a memory problems report.',
        },
        { complexity: 'O(1)' },
      ),
    },
    {
      name: 'memory|help',
      arity: 2,
      ...documented(
        {
          before72: 'Show helpful text about the different subcommands',
          from72: 'Returns helpful text about the different subcommands.',
        },
        { complexity: 'O(1)' },
      ),
    },
    {
      name: 'memory|malloc-stats',
      arity: 2,
      ...documented(
        {
          before72: 'Show allocator internal stats',
          from72: 'Returns the allocator statistics.',
        },
        { complexity: ALLOCATOR_COMPLEXITY },
      ),
    },
    {
      name: 'memory|purge',
      arity: 2,
      ...documented(
        {
          before72: 'Ask the allocator to release memory',
          from72: 'Asks the allocator to release memory.',
        },
        { complexity: ALLOCATOR_COMPLEXITY },
      ),
    },
    {
      name: 'memory|stats',
      arity: 2,
      ...documented(
        {
          before72: 'Show memory usage details',
          from72: 'Returns details about memory usage.',
        },
        { complexity: 'O(1)' },
      ),
    },
    {
      name: 'memory|usage',
      arity: -3,
      ...documented(
        {
          before72: 'Estimate the memory usage of a key',
          from72: 'Estimates the memory usage of a key.',
        },
        {
          complexity: 'O(N) where N is the number of samples.',
          arguments: [
            commandKeyArgument('key', 0),
            {
              name: 'count',
              type: 'integer',
              token: 'SAMPLES',
              flags: ['optional'],
            },
          ],
        },
      ),
    },
  ],
}

/**
 * MEMORY USAGE key [SAMPLES count], STATS, DOCTOR, MALLOC-STATS, PURGE, HELP
 * (#336). The byte counts are estimates (see above).
 */
export const memoryCommand = defineCommand({
  name: 'memory',
  noTouch: true,
  schema: t.object({
    subcommand: t.bulk(),
    args: t.variadic(t.bulk()),
  }),
  flags: ['readonly'],
  introspection,
  keys: ({ subcommand, args }) =>
    subcommandName(subcommand) === 'usage' ? args.slice(0, 1) : [],
  // `memoryGetKeys()` (db.c), which COMMAND GETKEYS asks on 6.2.
  rawKeys: ([, subcommand, key]) =>
    key && subcommandName(subcommand) === 'usage' ? [{ key, flags: [] }] : [],
  execute: ({ subcommand, args }, ctx) => {
    const { profile } = ctx.server
    const name = subcommandName(subcommand)
    const run = SUBCOMMANDS.get(name)
    if (!run) throw unknownSubcommandError('MEMORY', subcommand, profile)
    // Only USAGE takes arguments: a key, then options.
    if (args.length > 0 !== (name === 'usage')) {
      throw subcommandArityError('MEMORY', subcommand, profile)
    }
    return run(args, ctx)
  },
})

function subcommandName(subcommand: Buffer): string {
  return asciiLowerCase(subcommand.toString('latin1'))
}

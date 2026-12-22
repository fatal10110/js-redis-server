import { asciiLowerCase } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import { RedisCommandError, errors } from '../core/redis-error'
import { redisGlobMatch } from '../core/glob'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import type { CompatibilityProfile } from '../core/compatibility'
import type { RedisDataTypeName } from '../state'
import { formatLongDoubleAuto } from '../core/double-format'
import { hashEncoding } from '../state/hash-encoding'
import { setEncoding } from '../state/set-encoding'
import { zsetEncoding, zsetScanOrder } from '../state/zset-encoding'
import { array, parseClampedInt64Token, scoreBuffer } from './helpers'

type ScanMatcher = (value: Buffer) => boolean

type ScanOptions = {
  cursor: bigint
  match?: ScanMatcher
  count?: number
  type?: string
  noValues?: boolean
  noScores?: boolean
}

/**
 * What the keyed scans (HSCAN / SSCAN / ZSCAN) parse up front: the key and the
 * cursor. The options stay raw until the key has been looked up, because real
 * Redis parses them only then (`scanGenericCommand` runs after
 * `lookupKeyReadOrReply` and `checkType`): a missing key answers the empty scan
 * reply whatever follows the cursor, and a key of the wrong type answers
 * WRONGTYPE before any option error.
 */
type KeyedScanArgs = {
  key: Buffer
  cursor: bigint
  options: readonly Buffer[]
}

type ScanFilter = {
  match?: ScanMatcher
  type?: string
}

type ScanPageOptions = ScanFilter & {
  cursor: bigint
  count?: number
}

type ScanItem = {
  matchValue: Buffer
  values: RedisValue[]
  type?: RedisDataTypeName
}

export const keysCommand = defineCommand({
  name: 'keys',
  schema: t.object({
    pattern: t.bulk(),
  }),
  flags: ['readonly'],
  keys: () => [],
  execute: (args, ctx) => {
    const matches = createMatcher(args.pattern, ctx.server.profile)
    return array(
      ctx.db
        .entriesSnapshot()
        .filter(entry => matches(entry.key))
        .map(entry => RedisValue.bulkString(entry.key)),
    )
  },
})

export const scanCommand = defineCommand({
  name: 'scan',
  schema: createScanOptionsSchema(),
  flags: ['readonly', 'random'],
  keys: () => [],
  execute: (args, ctx) => {
    const items = ctx.db.entriesSnapshot().map(entry => ({
      matchValue: entry.key,
      values: [RedisValue.bulkString(entry.key)],
      type: entry.value.type,
    }))

    return pagedScanResult(items, args)
  },
})

export const hscanCommand = defineCommand({
  name: 'hscan',
  schema: createKeyedScanSchema(),
  flags: ['readonly', 'random'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const hash = ctx.db.getHash(args.key)
    if (!hash) {
      return emptyScanResult()
    }

    const options = parseScanOptions(
      args.options,
      0,
      'hscan',
      ctx.server.profile,
    )
    const entries = ctx.db.updateHash(args.key, hash =>
      Array.from(hash.entries()),
    )
    const items: ScanItem[] = entries.map(({ field, value }) => ({
      matchValue: field,
      values: options.noValues
        ? [RedisValue.bulkString(field)]
        : [RedisValue.bulkString(field), RedisValue.bulkString(value)],
    }))

    return hashEncoding(hash) === 'hashtable'
      ? pagedScanResult(items, { cursor: args.cursor, ...options })
      : wholeScanResult(items, options)
  },
})

export const sscanCommand = defineCommand({
  name: 'sscan',
  schema: createKeyedScanSchema(),
  flags: ['readonly', 'random'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const set = ctx.db.getSet(args.key)
    if (!set) {
      return emptyScanResult()
    }

    const options = parseScanOptions(
      args.options,
      0,
      'sscan',
      ctx.server.profile,
    )
    const items: ScanItem[] = []
    for (const member of set.members.values()) {
      items.push({
        matchValue: member,
        values: [RedisValue.bulkString(member)],
      })
    }

    return setEncoding(set) === 'hashtable'
      ? pagedScanResult(items, { cursor: args.cursor, ...options })
      : wholeScanResult(items, options)
  },
})

/**
 * A listpack score as ZSCAN prints it. From 7.0 a score `double2ll()` accepts,
 * an integer within ±2^62, is a listpack integer and prints all its digits,
 * where 7.0's `%.17g` replies turn to `1e+17`.
 */
function listpackScoreBuffer(
  score: number,
  profile: CompatibilityProfile,
): Buffer {
  const storedAsInteger =
    profile.has('zset.listpack-integer-scores') &&
    Number.isInteger(score) &&
    Math.abs(score) <= 2 ** 62
  return storedAsInteger
    ? Buffer.from(BigInt(score).toString())
    : scoreBuffer(score, profile)
}

export const zscanCommand = defineCommand({
  name: 'zscan',
  schema: createKeyedScanSchema(),
  flags: ['readonly', 'random'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const zset = ctx.db.getSortedSet(args.key)
    if (!zset) {
      return emptyScanResult()
    }

    const options = parseScanOptions(
      args.options,
      0,
      'zscan',
      ctx.server.profile,
    )
    // A listpack is walked in (score, member) order and spells a score as it
    // is stored; a skiplist's scanCallback() spells it with
    // ld2string(…, LD_STR_AUTO), `%.17Lg`, on every version (#512).
    const skiplist = zsetEncoding(zset) === 'skiplist'
    const items: ScanItem[] = []
    for (const entry of zsetScanOrder(zset)) {
      const score = skiplist
        ? Buffer.from(formatLongDoubleAuto(entry.score))
        : listpackScoreBuffer(entry.score, ctx.server.profile)
      items.push({
        matchValue: entry.member,
        values: options.noScores
          ? [RedisValue.bulkString(entry.member)]
          : [RedisValue.bulkString(entry.member), RedisValue.bulkString(score)],
      })
    }

    return skiplist
      ? pagedScanResult(items, { cursor: args.cursor, ...options })
      : wholeScanResult(items, options)
  },
})

export const scanCommands = [
  keysCommand,
  scanCommand,
  hscanCommand,
  sscanCommand,
  zscanCommand,
]

function createScanOptionsSchema() {
  return t.custom<ScanOptions>({ min: 1 }, (input, index, ctx) => {
    const cursor = parseCursor(readRequired(input, index, ctx.commandName))
    const options = parseScanOptions(input, index + 1, 'scan', ctx.profile)

    return {
      value: { cursor, ...options },
      nextIndex: input.length,
    }
  })
}

function createKeyedScanSchema() {
  const layout = { min: 2, keys: [0] }
  return t.custom<KeyedScanArgs>(layout, (input, index, ctx) => {
    const key = readRequired(input, index, ctx.commandName)
    // The cursor, unlike the options, is checked before the key is looked up
    // (`parseScanCursorOrReply` comes first in h/s/zscanCommand), so
    // `HSCAN missing abc` is `invalid cursor` rather than an empty scan.
    const cursor = parseCursor(readRequired(input, index + 1, ctx.commandName))

    return {
      value: { key, cursor, options: input.slice(index + 2) },
      nextIndex: input.length,
    }
  })
}

type ScanCommandName = 'scan' | 'hscan' | 'sscan' | 'zscan'

/** valkey's obj_type_name[], matched case-insensitively. */
const SCAN_TYPE_NAMES: ReadonlySet<string> = new Set([
  'string',
  'list',
  'set',
  'zset',
  'hash',
  'stream',
])

/**
 * The option loop of Redis's `scanGenericCommand`, left to right, stopping at
 * the first bad option. An option whose value is missing (`MATCH` as the last
 * argument) is not an arity error there: it falls through to `syntax error`
 * like any unknown word.
 */
function parseScanOptions(
  input: readonly Buffer[],
  index: number,
  command: ScanCommandName,
  profile: CompatibilityProfile,
): Omit<ScanOptions, 'cursor'> {
  const options: Omit<ScanOptions, 'cursor'> = {}
  let cursor = index

  while (cursor < input.length) {
    const option = asciiLowerCase(input[cursor].toString())
    const hasValue = cursor + 1 < input.length

    if (option === 'match' && hasValue) {
      options.match = createMatcher(input[cursor + 1], profile)
      cursor += 2
      continue
    }

    if (option === 'count' && hasValue) {
      options.count = parseCount(input[cursor + 1])
      cursor += 2
      continue
    }

    if (option === 'type' && command === 'scan' && hasValue) {
      const name = input[cursor + 1].toString()
      const type = asciiLowerCase(name)
      // Valkey 8.0 refuses a name it does not know, at the TYPE token;
      // redis through 8.0 keeps the check commented out and scans for a
      // type no key has.
      if (
        profile.has('scan.type-unknown-error') &&
        !SCAN_TYPE_NAMES.has(type)
      ) {
        throw new RedisCommandError(`unknown type name '${name}'`)
      }
      options.type = type
      cursor += 2
      continue
    }

    // Before Redis 7.4 / Valkey 8.0 NOVALUES is just an unknown option.
    if (option === 'novalues' && profile.has('hscan.novalues')) {
      if (command !== 'hscan') {
        throw new RedisCommandError('NOVALUES option can only be used in HSCAN')
      }
      options.noValues = true
      cursor++
      continue
    }

    // Valkey 8.0's ZSCAN NOSCORES, the NOVALUES rule for sorted sets.
    if (option === 'noscores' && profile.has('zscan.noscores')) {
      if (command !== 'zscan') {
        throw new RedisCommandError('NOSCORES option can only be used in ZSCAN')
      }
      options.noScores = true
      cursor++
      continue
    }

    throw errors.syntax()
  }

  return options
}

function readRequired(
  input: readonly Buffer[],
  index: number,
  commandName: string,
): Buffer {
  const value = input[index]
  if (!value) {
    throw new RedisCommandError(
      `wrong number of arguments for '${commandName}' command`,
    )
  }

  return value
}

function parseCursor(raw: Buffer): bigint {
  const value = raw.toString()
  // Redis parses the cursor as an unsigned 64-bit integer (strict_strtoull):
  // a leading sign or a value past UINT64_MAX is rejected as `invalid cursor`.
  if (!/^\d+$/.test(value)) {
    throw errors.invalidCursor()
  }

  const parsed = BigInt(value)
  if (parsed > 0xffffffffffffffffn) {
    throw errors.invalidCursor()
  }

  return parsed
}

function parseCount(raw: Buffer): number {
  const parsed = parseClampedInt64Token(raw)
  if (parsed <= 0) {
    throw errors.syntax()
  }

  return parsed
}

/**
 * KEYS and the SCAN family take exactly `*` as no filter (`allkeys` and
 * `use_pattern`, redis@7.0.15 db.c:747, 868), so it finds the empty key, field
 * or member, which the matcher itself does not match with any `*` (#692).
 */
function createMatcher(
  pattern: Buffer,
  profile: CompatibilityProfile,
): ScanMatcher {
  if (pattern.equals(MATCH_ALL)) {
    return () => true
  }

  return value => redisGlobMatch(pattern, value, profile)
}

/** `shared.emptyscan`: the reply for a keyed scan whose key does not exist. */
function emptyScanResult(): RedisResult {
  return wholeScanResult([], {})
}

/**
 * A keyed scan of a value in a compact encoding (intset, listpack, ziplist):
 * every element at once with cursor 0, whatever cursor and COUNT were given.
 * `scanGenericCommand()` pages only a hashtable or a skiplist (#657).
 */
function wholeScanResult(items: ScanItem[], filter: ScanFilter): RedisResult {
  return scanReply(items, 0, filter)
}

/**
 * One page of a hashtable, at least COUNT elements unless the scan ends.
 *
 * Like a real server's, the cursor is a place in hash order rather than an
 * index: the scan visits elements by ascending `scanPosition()`, which depends
 * on nothing but the element, and the cursor is the lowest position not
 * visited yet. Adding, deleting or expiring other elements between two calls
 * therefore never moves an element across the cursor, and one that is there
 * for the whole iteration is always returned (#685). Elements sharing a
 * position go out together, as a bucket does. Within a page they keep their
 * storage order.
 */
function pagedScanResult(
  items: ScanItem[],
  options: ScanPageOptions,
): RedisResult {
  const from = Number(options.cursor)
  const left = items
    .map(item => ({ item, position: scanPosition(item.matchValue) }))
    .filter(({ position }) => position >= from)
  const count = options.count ?? DEFAULT_SCAN_COUNT
  const positions = left.map(({ position }) => position).sort((a, b) => a - b)
  const last = positions[Math.min(count, positions.length) - 1]
  const nextCursor = positions.find(position => position > last) ?? 0
  const page = left
    .filter(({ position }) => position <= last)
    .map(({ item }) => item)

  return scanReply(page, nextCursor, options)
}

/** An element's fixed place in the scan order: its 32-bit FNV-1a hash. */
function scanPosition(id: Buffer): number {
  let hash = 0x811c9dc5
  for (const byte of id) {
    hash = Math.imul(hash ^ byte, 0x01000193)
  }
  return hash >>> 0
}

function scanReply(
  page: ScanItem[],
  nextCursor: number,
  filter: ScanFilter,
): RedisResult {
  const values = page
    .filter(item => matchesScanItem(item, filter))
    .flatMap(item => item.values)

  return RedisResult.create(
    RedisValue.array([
      RedisValue.bulkString(Buffer.from(nextCursor.toString())),
      RedisValue.array(values),
    ]),
  )
}

function matchesScanItem(item: ScanItem, options: ScanFilter): boolean {
  if (options.match !== undefined && !options.match(item.matchValue)) {
    return false
  }

  if (options.type !== undefined && item.type !== options.type) {
    return false
  }

  return true
}

const DEFAULT_SCAN_COUNT = 10
const MATCH_ALL = Buffer.from('*')

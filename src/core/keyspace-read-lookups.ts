import { equalsAscii } from './ascii-case'
import type { CommandPlan } from './command-definition'
import type { CompatibilityProfile } from './compatibility'
import { hyperLogLogRegisters, isHyperLogLogValue } from './hyperloglog-value'
import type { RedisExecutionContext } from './redis-context'
import type { RedisDatabase } from '../state/database'
import type { RedisDataValue } from '../state/data-types'

/**
 * Count each key {@link readLookupKeys} names as a keyspace hit or miss for
 * INFO, and publish `keymiss` for one that does not exist, when
 * `notify-keyspace-events` enables the class. Runs as the command is called,
 * after the policies and the command's `checkBeforeLookup`: a command queued by MULTI announces its misses when
 * EXEC runs it, and one that blocked looks its keys up again when a ready key
 * makes the server run it again (`blocking.reexecute-on-wake`).
 *
 * A write command that is propagated misses the same keys on the replicas,
 * which publish them under their own flags; so its misses are recorded
 * whatever this server's flags are.
 */
export function noteKeyLookups(
  plan: CommandPlan,
  ctx: RedisExecutionContext,
): void {
  const { profile, stats, notifyKeyspaceEvents: flags } = ctx.server
  const { name } = plan.definition
  const replayed = name in WRITE_READ_KEYS && !PROPAGATED_AS_SET.has(name)
  const published = flags.has('m') && (flags.has('K') || flags.has('E'))
  // OBJECT looks its key up with LOOKUP_NONOTIFY.
  const announces = name !== 'object' && (replayed || published)
  const db = ctx.db.lookingUp('read')
  const refuses = REFUSES[name]
  for (const key of readLookupKeys(plan, profile, db)) {
    const type = db.getType(key)
    if (type !== null) {
      stats.keyspaceHits++
      // The command fails here: it never looks the later keys up.
      if (refuses?.(type, key, db, plan, profile)) {
        return
      }
      continue
    }
    stats.keyspaceMisses++
    if (announces) db.announceKeyMiss(key, replayed)
    // XREADGROUP answers NOGROUP at the first stream that is missing.
    if (name === 'xreadgroup') {
      return
    }
  }
}

/**
 * The keys a command looks up for reading, in lookup order: a keyspace hit
 * or miss each, and a missing one is a `keymiss` keyspace notification (real
 * Redis publishes it from `lookupKeyRead`, never from `lookupKeyWrite`). The
 * executor announces the misses just before the command runs, so they precede
 * the command's own events, as in real Redis (`SET k v GET` on a missing key:
 * `keymiss`, `new`, `set`).
 *
 * A `readonly` command reads every key it names, with the exceptions in
 * {@link READONLY_OVERRIDES}; a write command reads none, except the ones in
 * {@link WRITE_READ_KEYS}. Verified against redis-server 6.2.14, 7.0.15,
 * 7.2.4, 8.0.0 and Valkey 8.0 / 9.0 (#514).
 */
export function readLookupKeys(
  plan: CommandPlan,
  profile: CompatibilityProfile,
  db: RedisDatabase,
): readonly Buffer[] {
  const name = plan.definition.name
  const keys = plan.keys
  if (plan.definition.flags.includes('readonly')) {
    const override = READONLY_OVERRIDES[name]
    return override ? override(keys, profile, plan, db) : keys
  }
  return WRITE_READ_KEYS[name]?.(keys, profile, plan, db) ?? []
}

/**
 * Whether the command itself looks its keys up for writing: a write command
 * that reads none, and SET, whose write lookup follows the read of its GET. The
 * others that read first replace the key without another look, or leave it.
 */
export function looksUpForWriting(
  plan: CommandPlan,
  profile: CompatibilityProfile,
  db: RedisDatabase,
): boolean {
  const { name, flags } = plan.definition
  if (!flags.includes('write') || name === 'migrate') return false
  return name === 'set' || readLookupKeys(plan, profile, db).length === 0
}

type ReadKeys = (
  keys: readonly Buffer[],
  profile: CompatibilityProfile,
  plan: CommandPlan,
  db: RedisDatabase,
) => readonly Buffer[]

const none: ReadKeys = () => []
const first: ReadKeys = keys => keys.slice(0, 1)
const sources: ReadKeys = keys => keys.slice(1)
// 6.2 looks these sources up with `lookupKeyWrite`.
const storeSources: ReadKeys = (keys, profile) =>
  profile.has('notify.keyspace.keymiss-store-sources') ? keys.slice(1) : []
// ZUNIONSTORE, ZINTERSTORE and ZDIFFSTORE list their sources first and the
// destination last (the order their key specs, and so cluster routing, use).
const zstoreSources: ReadKeys = (keys, profile) =>
  profile.has('notify.keyspace.keymiss-store-sources') ? keys.slice(0, -1) : []

/**
 * The streams XREAD / XREADGROUP look up while they read the IDs: through the
 * first whose ID they refuse, which stands in the arguments as its error
 * (#782).
 */
function throughRefusedId(
  keys: readonly Buffer[],
  plan: CommandPlan,
): readonly Buffer[] {
  const { streams } = (
    plan.args as { args: { streams: readonly { id: unknown }[] } }
  ).args
  const refused = streams.findIndex(({ id }) => id instanceof Error)
  return refused === -1 ? keys : keys.slice(0, refused + 1)
}

/**
 * XREAD and XREADGROUP look every stream up while parsing the IDs and, when
 * they take them all, again while serving them.
 */
function streamLookups(
  keys: readonly Buffer[],
  _profile: CompatibilityProfile,
  plan: CommandPlan,
): readonly Buffer[] {
  const parsed = throughRefusedId(keys, plan)
  return parsed === keys ? [...keys, ...keys] : parsed
}

const READONLY_OVERRIDES: Readonly<Record<string, ReadKeys>> = {
  // WATCH and MEMORY USAGE check a key without looking it up; a script's keys
  // are only names.
  watch: none,
  memory: none,
  eval_ro: none,
  evalsha_ro: none,
  fcall_ro: none,
  // A single-key PFCOUNT is a write lookup on 6.2 (it may update the cached
  // cardinality); several keys are read on every version.
  pfcount: (keys, profile) =>
    keys.length === 1 && !profile.has('notify.keyspace.keymiss-store-sources')
      ? []
      : keys,
  // A count of 0 is answered before the key is looked up.
  vrandmember: (keys, _profile, plan) =>
    (plan.args as { count?: bigint }).count === 0n ? [] : keys,
  xread: streamLookups,
}

const WRITE_READ_KEYS: Readonly<Record<string, ReadKeys>> = {
  // The GET family reads the old value with `lookupKeyRead`.
  getset: first,
  getdel: first,
  getex: first,
  // BITFIELD with only GET and OVERFLOW operations takes
  // `bitfieldGeneric`'s read-only branch (`lookupKeyRead`); a SET or INCRBY
  // looks the key up for writing, and a syntax error looks nothing up.
  bitfield: (keys, _profile, { rawArgs }) =>
    bitfieldReadsOnly(rawArgs.slice(1)) ? keys.slice(0, 1) : [],
  // Valkey 9.0's HGETEX looks the hash up with `lookupKeyRead`; Redis 8.0's
  // with `lookupKeyWrite` (t_hash.c).
  hgetex: (keys, profile) =>
    profile.has('notify.keyspace.keymiss-hgetex') ? keys.slice(0, 1) : [],
  // SET GET reads the old value; 6.2 checks NX / XX first, with a write lookup
  // (redis@6.2.14 t_string.c:103-112, #813).
  set: (keys, profile, plan, db) => {
    const { get, condition } = plan.args as {
      get?: boolean
      condition?: string
    }
    const refused =
      condition === 'XX' &&
      !profile.has('set.nx-get') &&
      db.getType(keys[0]) === null
    return get && !refused ? keys : []
  },
  // Every source; PFMERGE's loop starts at the destination.
  bitop: sources,
  pfmerge: keys => keys,
  georadius: first,
  georadiusbymember: first,
  geosearchstore: sources,
  sinterstore: storeSources,
  sunionstore: storeSources,
  sdiffstore: storeSources,
  zunionstore: zstoreSources,
  zinterstore: zstoreSources,
  zdiffstore: zstoreSources,
  zrangestore: storeSources,
  copy: (keys, profile) =>
    profile.has('notify.keyspace.keymiss-store-sources')
      ? keys.slice(0, 1)
      : [],
  // SORT reads its key; with STORE, 6.2 looks it up for writing.
  sort: (keys, profile) =>
    keys.length > 1 && !profile.has('notify.keyspace.keymiss-store-sources')
      ? []
      : keys.slice(0, 1),
  // Up to the first missing stream (see noteKeyLookups).
  xreadgroup: streamLookups,
  // Each looks the stream up with `lookupKeyRead` (t_stream.c), on 6.2 too.
  xack: first,
  xclaim: first,
  xautoclaim: first,
}

/** Propagated as a plain SET, which looks nothing up for reading. */
const PROPAGATED_AS_SET: ReadonlySet<string> = new Set(['set', 'getset'])

type Refuses = (
  type: RedisDataValue['type'],
  key: Buffer,
  db: RedisDatabase,
  plan: CommandPlan,
  profile: CompatibilityProfile,
) => boolean

const notSet: Refuses = type => type !== 'set'
const notZsetOrSet: Refuses = type => type !== 'zset' && type !== 'set'
const notString: Refuses = type => type !== 'string'
const notStream: Refuses = type => type !== 'stream'
const notHyperLogLog: Refuses = (type, key, db, _plan, profile) => {
  const value = type === 'string' ? db.readString(key) : null
  return (
    value === null ||
    !isHyperLogLogValue(value) ||
    hyperLogLogRegisters(value, profile.has('hyperloglog.overflow-check')) ===
      null
  )
}

/**
 * Whether a command that reads several keys fails on this one. Real Redis
 * checks each key right after looking it up, so the misses before a refused key
 * are announced and those after it are not (#705). LCS is not here: it looks
 * both keys up before it checks either. Verified against redis-server 6.2.14,
 * 7.0.15, 7.2.4, 7.4.4, 8.0.0 and Valkey 8.0.0 / 9.0.0.
 */
const REFUSES: Readonly<Record<string, Refuses>> = {
  sinter: notSet,
  sunion: notSet,
  sdiff: notSet,
  sintercard: notSet,
  sinterstore: notSet,
  sunionstore: notSet,
  sdiffstore: notSet,
  zunion: notZsetOrSet,
  zinter: notZsetOrSet,
  zdiff: notZsetOrSet,
  zintercard: notZsetOrSet,
  zunionstore: notZsetOrSet,
  zinterstore: notZsetOrSet,
  zdiffstore: notZsetOrSet,
  bitop: notString,
  pfcount: notHyperLogLog,
  pfmerge: notHyperLogLog,
  xread: notStream,
  // NOGROUP for a stream without the group.
  xreadgroup: (type, key, db, plan) => {
    const { group } = (plan.args as { args: { group: Buffer } }).args
    return (
      type !== 'stream' ||
      !db.readStream(key)?.groups.has(group.toString('hex'))
    )
  },
}

/**
 * Whether BITFIELD's operations (the arguments after the key) are all GET or
 * OVERFLOW and complete, as `bitfieldGeneric` parses them before its lookup.
 */
function bitfieldReadsOnly(ops: readonly Buffer[]): boolean {
  let i = 0
  while (i < ops.length) {
    const op = ops[i]
    const width = equalsAscii(op, 'get')
      ? 3
      : equalsAscii(op, 'overflow')
        ? 2
        : 0
    if (width === 0 || i + width > ops.length) {
      return false
    }
    i += width
  }
  return true
}

// DUMP / RESTORE payloads (cluster.c createDumpPayload / verifyDumpPayload):
//
//   <RDB type byte> <rdbSaveObject body> <RDB version, 2 bytes LE> <CRC-64, 8 bytes LE>
//
// The body is what each profile's rdb.c writes for the encoding a real
// server would hold the value in. Hashes, sets and sorted sets record that
// encoding, so one that shrank after a conversion is still written as a
// hashtable or skiplist (#732), and a listpackex left without field TTLs as a
// listpackex (#734). For lists and streams it is derived from the current
// content and the encoding limits in CONFIG, as a key written by plain appends
// would be held: a list trimmed back below a node or a stream with XDEL
// tombstones may DUMP to other bytes on a real server. RESTORE reads every
// encoding either way. Reusable by MIGRATE.

import type { CompatibilityProfile } from '../../core/compatibility'
import {
  formatRedisDouble,
  type DoubleFormatProfile,
} from '../../core/double-format'
import { exactInt64 } from '../../core/int64'
import type {
  RedisDataValue,
  RedisHashData,
  RedisHashField,
  RedisListData,
  RedisListNode,
  RedisSetData,
  RedisSortedSetData,
  RedisSortedSetMember,
  RedisStreamConsumer,
  RedisStreamConsumerGroup,
  RedisStreamData,
  RedisStreamEntry,
  RedisStreamNode,
  RedisStreamPendingEntry,
  StoredView,
  StreamId,
} from '../data-types'
import { createSetData } from '../data-types'
import {
  firstHashFieldExpiry,
  hashEncoding,
  hashMinExpire,
  placeHashField,
} from '../hash-encoding'
import { addSetMember, intsetValue, setEncoding } from '../set-encoding'
import {
  streamEstimateEntriesRead,
  type StreamLagRules,
} from '../stream-groups'
import { streamIdKey } from '../stream-ids'
import {
  STREAM_ITEM_FLAG_DELETED,
  STREAM_ITEM_FLAG_SAMEFIELDS,
  STREAM_NODE_MAX_BYTES,
  STREAM_NODE_MAX_ENTRIES,
  streamEntryElements,
  streamFieldNames,
  streamMasterElements,
} from '../stream-nodes'
import { readVectorSet, writeVectorSet } from './vector-set'
import {
  builtList,
  builtQuicklist,
  isLargeListElement,
  nodeExceedsLimit,
  packedListNode,
  plainListNode,
  type ListEncodingRules,
} from '../list-encoding'
import { zsetEncoding } from '../zset-encoding'
import { crc64 } from './crc64'
import { RdbFormatError } from './format-error'
import { parseDoubleText, RdbReader, RdbWriter } from './io'
import {
  decodeIntset,
  decodeListpack,
  decodeZiplist,
  decodeZipmap,
  encodeIntset,
  encodeListpack,
  encodeZiplist,
  LISTPACK_EMPTY_BYTES,
  listpackEntry,
  listpackFromEntries,
  ziplistInsertOverhead,
  type PackedElement,
} from './packed'

export { RdbFormatError }

/** RDB object type bytes (rdb.h). */
export const RDB_TYPE = Object.freeze({
  STRING: 0,
  LIST: 1,
  SET: 2,
  ZSET: 3,
  HASH: 4,
  ZSET_2: 5,
  /** A module's value; the vector set is the only one there is. */
  MODULE_2: 7,
  HASH_ZIPMAP: 9,
  LIST_ZIPLIST: 10,
  SET_INTSET: 11,
  ZSET_ZIPLIST: 12,
  HASH_ZIPLIST: 13,
  LIST_QUICKLIST: 14,
  STREAM_LISTPACKS: 15,
  HASH_LISTPACK: 16,
  ZSET_LISTPACK: 17,
  LIST_QUICKLIST_2: 18,
  STREAM_LISTPACKS_2: 19,
  SET_LISTPACK: 20,
  STREAM_LISTPACKS_3: 21,
  /** Valkey 9.0: a hashtable hash whose fields carry expiry times. */
  VALKEY_HASH_2: 22,
  /** Redis 7.4+: a hashtable hash with field TTLs. */
  HASH_METADATA: 24,
  /** Redis 7.4+: a listpack hash with field TTLs. */
  HASH_LISTPACK_EX: 25,
})

/** How one compatibility profile writes and reads payloads. */
export type RdbFormat = {
  /** RDB_VERSION, the payload footer's version. */
  readonly version: number
  /** RDB 10 (Redis 7.0): listpacks replace ziplists (types 16-19). */
  readonly listpacks: boolean
  /** Redis / Valkey 7.2: listpack lists and sets, stream type 21. */
  readonly listpackSets: boolean
  /** A list element over the node size limit gets a PLAIN quicklist node. */
  readonly plainLargeListElements: boolean
  /** Hash field TTLs: Redis 7.4's types 24 / 25, Valkey 9.0's type 22. */
  readonly hashFieldExpiry: 'redis' | 'valkey' | null
  /** Redis 8.0's vectorset module. */
  readonly vectorSets: boolean
  /**
   * Valkey 9.0 `rdbIsVersionAccepted()`: versions 1-11 and its own 80 only;
   * every other server accepts any version up to its own.
   */
  readonly foreignVersionRange: boolean
  /** How scores print into a ziplist / listpack (`d2string()`). */
  readonly doubles: DoubleFormatProfile
  /** Estimates a pre-7.0 group's entries_read the way XINFO does. */
  readonly streamLag: StreamLagRules
}

/** The payload format of `profile` (see the `rdb.version-*` gates). */
export function rdbFormatFor(profile: CompatibilityProfile): RdbFormat {
  const v80 = profile.has('rdb.version-80')
  const v12 = profile.has('rdb.version-12')
  const v11 = profile.has('rdb.version-11')
  const v10 = profile.has('rdb.version-10')
  return {
    version: v80 ? 80 : v12 ? 12 : v11 ? 11 : v10 ? 10 : 9,
    listpacks: v10,
    listpackSets: v11,
    plainLargeListElements: profile.has('list.large-element-plain-node'),
    hashFieldExpiry: v80 ? 'valkey' : v12 ? 'redis' : null,
    vectorSets: profile.has('rdb.vector-sets'),
    foreignVersionRange: v80,
    doubles: profile,
    streamLag: {
      tombstoneCheck: profile.has('stream.group-lag-tombstone-check'),
      readFirstIdCheck: profile.has('stream.group-lag-read-first-id-check'),
      shortcuts: profile.has('stream.group-lag-shortcuts'),
    },
  }
}

/** The CONFIG limits that decide a value's encoding. */
export type EncodingLimits = {
  readonly hashMaxListpackEntries: number
  readonly hashMaxListpackValue: number
  readonly listMaxListpackSize: number
  readonly setMaxIntsetEntries: number
  readonly setMaxListpackEntries: number
  readonly setMaxListpackValue: number
  readonly zsetMaxListpackEntries: number
  readonly zsetMaxListpackValue: number
  readonly streamNodeMaxBytes: number
  readonly streamNodeMaxEntries: number
}

export const DEFAULT_ENCODING_LIMITS: EncodingLimits = Object.freeze({
  hashMaxListpackEntries: 512,
  hashMaxListpackValue: 64,
  listMaxListpackSize: -2,
  setMaxIntsetEntries: 512,
  setMaxListpackEntries: 128,
  setMaxListpackValue: 64,
  zsetMaxListpackEntries: 128,
  zsetMaxListpackValue: 64,
  streamNodeMaxBytes: STREAM_NODE_MAX_BYTES,
  streamNodeMaxEntries: STREAM_NODE_MAX_ENTRIES,
})

// ---------------------------------------------------------------------------
// Payload framing
// ---------------------------------------------------------------------------

/** DUMP's reply for `value`: type, body, version and checksum. */
export function createDumpPayload(
  value: StoredView<RedisDataValue>,
  format: RdbFormat,
  now: number,
  limits: EncodingLimits = DEFAULT_ENCODING_LIMITS,
): Buffer {
  const body = serializeValue(value, format, now, limits)
  const version = Buffer.alloc(2)
  version.writeUInt16LE(format.version)
  const signed = Buffer.concat([body, version])
  return Buffer.concat([signed, crc64(signed)])
}

/**
 * `verifyDumpPayload()`: the type byte and body of `payload` when its footer
 * carries a version `format` accepts and a matching checksum, else null
 * (`DUMP payload version or checksum are wrong`).
 */
export function verifyDumpPayload(
  payload: Buffer,
  format: RdbFormat,
): Buffer | null {
  if (payload.length < 10) return null
  const footer = payload.length - 10
  const version = payload.readUInt16LE(footer)
  const accepted = format.foreignVersionRange
    ? (version >= 1 && version <= 11) || version === format.version
    : version <= format.version
  if (!accepted) return null
  const expected = crc64(payload.subarray(0, payload.length - 8))
  if (!expected.equals(payload.subarray(payload.length - 8))) return null
  return payload.subarray(0, footer)
}

/**
 * RESTORE's `rdbLoadObjectType()` + `rdbLoadObject()` of a verified body.
 * Throws {@link RdbFormatError} for anything a real server would refuse
 * (and, unlike a real server, for a truncated body, which real servers turn
 * into a key holding whatever parsed). Bytes after a complete value are
 * ignored, as real servers do.
 */
export function deserializeValue(
  body: Buffer,
  format: RdbFormat,
  limits: EncodingLimits = DEFAULT_ENCODING_LIMITS,
): RedisDataValue {
  const reader = new RdbReader(body)
  const type = reader.byte()
  if (!typeKnown(type, format)) throw new RdbFormatError()
  try {
    return loadObject(type, reader, limits, format)
  } catch (error) {
    if (error instanceof RdbFormatError) throw error
    // Buffer reads past the end, BigInt conversions and the like.
    throw new RdbFormatError()
  }
}

function typeKnown(type: number, format: RdbFormat): boolean {
  if ((type >= 0 && type <= 5) || (type >= 9 && type <= 15)) return true
  if (type === RDB_TYPE.MODULE_2) return format.vectorSets
  if (type >= 16 && type <= 19) return format.listpacks
  if (type === 20 || type === 21) return format.listpackSets
  if (type === RDB_TYPE.VALKEY_HASH_2)
    return format.hashFieldExpiry === 'valkey'
  if (type === RDB_TYPE.HASH_METADATA || type === RDB_TYPE.HASH_LISTPACK_EX) {
    return format.hashFieldExpiry === 'redis'
  }
  return false
}

// ---------------------------------------------------------------------------
// Serialize
// ---------------------------------------------------------------------------

/** The type byte and `rdbSaveObject()` body of `value`. */
export function serializeValue(
  value: StoredView<RedisDataValue>,
  format: RdbFormat,
  now: number,
  limits: EncodingLimits = DEFAULT_ENCODING_LIMITS,
): Buffer {
  const w = new RdbWriter()
  switch (value.type) {
    case 'string':
      w.byte(RDB_TYPE.STRING).string(value.value)
      break
    case 'list':
      writeList(w, value, format, limits)
      break
    case 'set':
      writeSet(w, value, format)
      break
    case 'zset':
      writeZset(w, value, format)
      break
    case 'hash':
      writeHash(w, value, format, now)
      break
    case 'stream':
      writeStream(w, value, format, limits)
      break
    case 'vectorset':
      writeVectorSet(w.byte(RDB_TYPE.MODULE_2), value)
      break
  }
  return w.toBuffer()
}

/**
 * `rdbSavedObjectLen()`: the length of a serialized value as the real servers
 * count it, without the type byte. They also leave out the deadlines of a hash
 * with field TTLs: the one ahead of Redis's types 24 / 25, and the one of each
 * field in Valkey's type 22.
 */
export function savedObjectLength(
  value: StoredView<RedisDataValue>,
  format: RdbFormat,
  now: number,
  limits: EncodingLimits = DEFAULT_ENCODING_LIMITS,
): number {
  const payload = serializeValue(value, format, now, limits)
  const length = payload.length - 1
  if (value.type !== 'hash') return length
  switch (payload[0]) {
    case RDB_TYPE.HASH_METADATA:
    case RDB_TYPE.HASH_LISTPACK_EX:
      return length - 8
    case RDB_TYPE.VALKEY_HASH_2:
      return length - 8 * value.fields.size
    default:
      return length
  }
}

const SIZE_ESTIMATE_OVERHEAD = 8

/**
 * The quicklist nodes RPUSH builds for `values`: an element joins the tail
 * node while `_quicklistNodeAllowInsert()` lets it (the node's bytes, plus
 * the element, plus 6.2's ziplist / 7.0's fixed overhead estimate, within
 * the fill limit). From 7.2 a list starts as one plain listpack and turns
 * into a quicklist (that listpack becoming the first node) only when the
 * next push would exceed the limit (`listTypeTryConvertListpack()`).
 */
type QuicklistNode = { plain: boolean; values: Buffer[] }

function quicklistNodes(
  values: readonly Buffer[],
  format: RdbFormat,
  fill: number,
): QuicklistNode[] {
  const nodes: QuicklistNode[] = []
  let node: QuicklistNode | null = null
  let nodeBytes = 0
  let prevEntry = 0
  let listpackPhase = format.listpackSets
  const emptyBytes = format.listpacks ? 7 : 11

  for (const value of values) {
    const len = value.length
    let join = false
    if (node && listpackPhase) {
      join = !nodeExceedsLimit(fill, nodeBytes + len, node.values.length + 1)
      // Converted: the listpack is now the tail node, which the push tries
      // with the quicklist estimate below.
      if (!join) listpackPhase = false
    } else if (listpackPhase && nodeExceedsLimit(fill, emptyBytes + len, 1)) {
      listpackPhase = false
    }
    const large = format.plainLargeListElements && isLargeListElement(fill, len)
    if (large) {
      nodes.push({ plain: true, values: [value] })
      node = null
      continue
    }
    if (node && !node.plain && !join && !listpackPhase) {
      const estimate = format.listpacks
        ? nodeBytes + len + SIZE_ESTIMATE_OVERHEAD
        : nodeBytes + len + ziplistInsertOverhead(len)
      join = !nodeExceedsLimit(fill, estimate, node.values.length + 1)
    }
    if (!node || !join) {
      node = { plain: false, values: [] }
      nodes.push(node)
      nodeBytes = emptyBytes
      prevEntry = 0
    }
    node.values.push(value)
    if (format.listpacks) {
      nodeBytes += listpackEntry(value).length
    } else {
      const entry = ziplistEntryLength(value, prevEntry)
      nodeBytes += entry
      prevEntry = entry
    }
  }
  return nodes
}

/** The nodes RPUSH builds for `values`, as their lengths and sizes. */
export function quicklistNodeSizes(
  values: readonly Buffer[],
  format: RdbFormat,
  limits: EncodingLimits,
): RedisListNode[] {
  const pack = format.listpacks ? encodeListpack : encodeZiplist
  return quicklistNodes(values, format, limits.listMaxListpackSize).map(
    node => ({
      count: node.values.length,
      bytes: node.plain ? node.values[0].length : pack(node.values).length,
    }),
  )
}

/**
 * The nodes a real server would write for `list`: the ones it holds, which can
 * be short after removals or another `list-max-listpack-size`. A list without
 * them (before 7.2, or stored by a caller of the state API) gets the nodes
 * RPUSH builds.
 */
function heldNodes(
  list: StoredView<RedisListData>,
  format: RdbFormat,
  limits: EncodingLimits,
): QuicklistNode[] {
  if (!format.listpackSets || !list.nodes) {
    return quicklistNodes(list.values, format, limits.listMaxListpackSize)
  }
  let start = 0
  return list.nodes.map(({ count, plain = false }) => {
    const values = list.values.slice(start, start + count)
    start += count
    return { plain, values }
  })
}

function ziplistEntryLength(value: Buffer, prevEntry: number): number {
  // prevlen + encoding + data, as encodeZiplist() lays the entry out.
  return encodeZiplist([value]).length - 11 + (prevEntry < 254 ? 0 : 4)
}

function writeList(
  w: RdbWriter,
  list: StoredView<RedisListData>,
  format: RdbFormat,
  limits: EncodingLimits,
): void {
  const nodes = heldNodes(list, format, limits)
  if (!format.listpacks) {
    w.byte(RDB_TYPE.LIST_QUICKLIST).len(nodes.length)
    for (const node of nodes) w.string(encodeZiplist(node.values))
    return
  }
  w.byte(RDB_TYPE.LIST_QUICKLIST_2).len(nodes.length)
  for (const node of nodes) {
    if (node.plain) {
      w.len(1).string(node.values[0]) // QUICKLIST_NODE_CONTAINER_PLAIN
    } else {
      w.len(2).string(encodeListpack(node.values)) // ..._PACKED
    }
  }
}

function writeSet(
  w: RdbWriter,
  set: StoredView<RedisSetData>,
  format: RdbFormat,
): void {
  const members = Array.from(set.members.values())
  const encoding = setEncoding(set)
  if (encoding === 'intset') {
    const values = members.map(member => intsetValue(member) ?? 0n)
    values.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0))
    w.byte(RDB_TYPE.SET_INTSET).string(encodeIntset(values))
    return
  }
  // Before 7.2 every set that is not an intset is a hashtable.
  if (format.listpackSets && encoding === 'listpack') {
    w.byte(RDB_TYPE.SET_LISTPACK).string(encodeListpack(members))
    return
  }
  w.byte(RDB_TYPE.SET).len(members.length)
  for (const member of members) w.string(member)
}

const LLONG_HALF = 2 ** 62

/**
 * A score as `zzlInsertAt()` stores it: 7.0+ appends an integral score
 * within ±2^62 (`double2ll()`) as an integer, anything else as `d2string()`
 * text; 6.2's ziplist stores the text, integers only within ±(2^52 - 1).
 */
function scoreElement(score: number, format: RdbFormat): PackedElement {
  if (format.listpacks) {
    if (Number.isInteger(score) && Math.abs(score) <= LLONG_HALF) {
      return BigInt(score)
    }
    return Buffer.from(formatRedisDouble(score, format.doubles))
  }
  if (score === 0) return Buffer.from(Object.is(score, -0) ? '-0' : '0')
  if (Number.isInteger(score) && Math.abs(score) < 2 ** 52) {
    return Buffer.from(BigInt(score).toString())
  }
  return Buffer.from(formatRedisDouble(score, format.doubles))
}

function sortedMembers(
  zset: StoredView<RedisSortedSetData>,
): RedisSortedSetMember[] {
  return Array.from(zset.members.values()).sort(
    (a, b) =>
      (a.score < b.score ? -1 : a.score > b.score ? 1 : 0) ||
      Buffer.compare(a.member, b.member),
  )
}

function writeZset(
  w: RdbWriter,
  zset: StoredView<RedisSortedSetData>,
  format: RdbFormat,
): void {
  const members = sortedMembers(zset)
  if (zsetEncoding(zset) === 'listpack') {
    const elements: PackedElement[] = []
    for (const { member, score } of members) {
      elements.push(member, scoreElement(score, format))
    }
    if (format.listpacks) {
      w.byte(RDB_TYPE.ZSET_LISTPACK).string(encodeListpack(elements))
    } else {
      const texts = elements.map(e =>
        typeof e === 'bigint' ? Buffer.from(e.toString()) : e,
      )
      w.byte(RDB_TYPE.ZSET_ZIPLIST).string(encodeZiplist(texts))
    }
    return
  }
  // ZSET_2 walks the skiplist from the tail: highest score first.
  w.byte(RDB_TYPE.ZSET_2).len(members.length)
  for (let i = members.length - 1; i >= 0; i--) {
    w.string(members[i].member).binaryDouble(members[i].score)
  }
}

function writeHash(
  w: RdbWriter,
  hash: StoredView<RedisHashData>,
  format: RdbFormat,
  now: number,
): void {
  const fields = Array.from(hash.fields.values())
  const encoding = hashEncoding(hash)

  if (encoding === 'listpackex') {
    const elements = fields.flatMap((f): PackedElement[] => [
      f.field,
      f.value,
      BigInt(f.expiresAt ?? 0),
    ])
    w.byte(RDB_TYPE.HASH_LISTPACK_EX).millis(hashMinExpire(hash, now) ?? 0)
    w.string(encodeListpack(elements))
    return
  }

  const deadlines = fields.flatMap(f =>
    f.expiresAt === undefined ? [] : [BigInt(f.expiresAt)],
  )
  const withTtl = deadlines.length > 0

  if (withTtl && format.hashFieldExpiry === 'redis') {
    const minExpire = deadlines.reduce((a, b) => (b < a ? b : a))
    w.byte(RDB_TYPE.HASH_METADATA).millis(minExpire).len(fields.length)
    for (const f of fields) {
      w.len(
        f.expiresAt === undefined ? 0 : BigInt(f.expiresAt) - minExpire + 1n,
      )
      w.string(f.field).string(f.value)
    }
    return
  }

  if (withTtl && format.hashFieldExpiry === 'valkey') {
    w.byte(RDB_TYPE.VALKEY_HASH_2).len(fields.length)
    for (const f of fields) {
      w.string(f.field)
        .string(f.value)
        .millis(f.expiresAt ?? -1)
    }
    return
  }

  if (encoding === 'listpack') {
    const elements = fields.flatMap(f => [f.field, f.value])
    if (format.listpacks) {
      w.byte(RDB_TYPE.HASH_LISTPACK).string(encodeListpack(elements))
    } else {
      w.byte(RDB_TYPE.HASH_ZIPLIST).string(encodeZiplist(elements))
    }
    return
  }
  w.byte(RDB_TYPE.HASH).len(fields.length)
  for (const f of fields) w.string(f.field).string(f.value)
}

const STREAM_LISTPACK_MAX_SIZE = 1 << 30

function streamIdBytes(id: StreamId): Buffer {
  const out = Buffer.alloc(16)
  out.writeBigUInt64BE(id.ms, 0)
  out.writeBigUInt64BE(id.seq, 8)
  return out
}

function readStreamId(bytes: Buffer): StreamId {
  if (bytes.length !== 16) throw new RdbFormatError()
  return { ms: bytes.readBigUInt64BE(0), seq: bytes.readBigUInt64BE(8) }
}

function compareBytes(a: Buffer, b: Buffer): number {
  return Buffer.compare(a, b)
}

function compareIds(a: StreamId, b: StreamId): number {
  if (a.ms !== b.ms) return a.ms < b.ms ? -1 : 1
  if (a.seq !== b.seq) return a.seq < b.seq ? -1 : 1
  return 0
}

type PackedStreamNode = {
  master: { id: StreamId; fields: Buffer[] }
  count: number
  entries: Buffer[]
  bytes: number
}

/** The listpack nodes `streamAppendItem()` builds for `entries`. */
function packStreamNodes(
  entries: readonly StoredView<RedisStreamEntry>[],
  limits: EncodingLimits,
): PackedStreamNode[] {
  let maxBytes = limits.streamNodeMaxBytes
  if (maxBytes === 0 || maxBytes > STREAM_LISTPACK_MAX_SIZE) {
    maxBytes = STREAM_LISTPACK_MAX_SIZE
  }
  const nodes: PackedStreamNode[] = []
  let node: PackedStreamNode | null = null
  for (const entry of entries) {
    const totelelen = entry.fields.reduce((sum, f) => sum + f.length, 0)
    if (
      node &&
      (node.bytes + totelelen >= maxBytes ||
        (limits.streamNodeMaxEntries > 0 &&
          node.count >= limits.streamNodeMaxEntries))
    ) {
      node = null
    }
    if (!node) {
      node = {
        master: { id: entry.id, fields: streamFieldNames(entry) },
        count: 0,
        entries: streamMasterElements(entry).map(listpackEntry),
        bytes: 0,
      }
      nodes.push(node)
    }
    node.entries.push(
      ...streamEntryElements(node.master, entry).map(listpackEntry),
    )
    node.count += 1
    node.entries[0] = listpackEntry(BigInt(node.count))
    node.bytes =
      LISTPACK_EMPTY_BYTES +
      node.entries.reduce((sum, encoded) => sum + encoded.length, 0)
  }
  return nodes
}

function writeStream(
  w: RdbWriter,
  stream: StoredView<RedisStreamData>,
  format: RdbFormat,
  limits: EncodingLimits,
): void {
  const version = format.listpackSets ? 3 : format.listpacks ? 2 : 1
  w.byte(
    version === 3
      ? RDB_TYPE.STREAM_LISTPACKS_3
      : version === 2
        ? RDB_TYPE.STREAM_LISTPACKS_2
        : RDB_TYPE.STREAM_LISTPACKS,
  )
  const nodes = packStreamNodes(stream.entries, limits)
  w.len(nodes.length)
  for (const node of nodes) {
    w.string(streamIdBytes(node.master.id))
    w.string(listpackFromEntries(node.entries))
  }
  w.len(stream.entries.length)
  w.len(stream.lastId.ms).len(stream.lastId.seq)
  if (version >= 2) {
    const first = stream.entries[0]?.id ?? { ms: 0n, seq: 0n }
    w.len(first.ms).len(first.seq)
    w.len(stream.maxDeletedEntryId.ms).len(stream.maxDeletedEntryId.seq)
    w.len(stream.entriesAdded)
  }

  const groups = Array.from(stream.groups.values()).sort((a, b) =>
    compareBytes(a.name, b.name),
  )
  w.len(groups.length)
  for (const group of groups) {
    w.string(group.name)
    w.len(group.lastDeliveredId.ms).len(group.lastDeliveredId.seq)
    if (version >= 2) w.len(group.entriesRead ?? -1n)

    const pending = Array.from(group.pending.values()).sort((a, b) =>
      compareIds(a.id, b.id),
    )
    w.len(pending.length)
    for (const p of pending) {
      w.raw(streamIdBytes(p.id)).millis(p.deliveredAt).len(p.deliveryCount)
    }

    const consumers = Array.from(group.consumers.entries()).sort((a, b) =>
      compareBytes(a[1].name, b[1].name),
    )
    w.len(consumers.length)
    for (const [consumerId, consumer] of consumers) {
      w.string(consumer.name).millis(consumer.seenAt)
      if (version >= 3) w.millis(consumer.activeAt ?? -1)
      const owned = pending.filter(p => p.consumerId === consumerId)
      w.len(owned.length)
      for (const p of owned) w.raw(streamIdBytes(p.id))
    }
  }
}

// ---------------------------------------------------------------------------
// Deserialize
// ---------------------------------------------------------------------------

function elementBytes(element: PackedElement): Buffer {
  return typeof element === 'bigint' ? Buffer.from(element.toString()) : element
}

function loadObject(
  type: number,
  r: RdbReader,
  limits: EncodingLimits,
  format: RdbFormat,
): RedisDataValue {
  switch (type) {
    case RDB_TYPE.STRING:
      return { type: 'string', value: r.string() }

    case RDB_TYPE.MODULE_2:
      return readVectorSet(r)

    case RDB_TYPE.LIST: {
      const n = r.len()
      const values: Buffer[] = []
      for (let i = 0; i < n; i++) values.push(r.string())
      return buildList(values, listRules(format, limits))
    }
    case RDB_TYPE.LIST_ZIPLIST: {
      const values = decodeZiplist(r.string()).map(elementBytes)
      if (values.length === 0) throw new RdbFormatError()
      // The one list type rdbLoadObject() never turns into a listpack.
      return builtQuicklist(values, listRules(format, limits))
    }
    case RDB_TYPE.LIST_QUICKLIST:
    case RDB_TYPE.LIST_QUICKLIST_2: {
      const n = r.len()
      const values: Buffer[] = []
      const nodes: RedisListNode[] = []
      const addPacked = (elements: Buffer[]) => {
        if (elements.length === 0) return
        nodes.push(packedListNode(elements))
        values.push(...elements)
      }
      for (let i = 0; i < n; i++) {
        if (type === RDB_TYPE.LIST_QUICKLIST) {
          addPacked(decodeZiplist(r.string()).map(elementBytes))
          continue
        }
        const container = r.len()
        if (container === 1) {
          const value = r.string() // QUICKLIST_NODE_CONTAINER_PLAIN
          nodes.push(plainListNode(value))
          values.push(value)
        } else if (container === 2) {
          addPacked(decodeListpack(r.string()).map(elementBytes))
        } else {
          throw new RdbFormatError()
        }
      }
      return buildList(values, listRules(format, limits), nodes)
    }

    case RDB_TYPE.SET: {
      // Added one by one to an empty intset, or to a hashtable when there
      // are too many for one.
      const n = r.len()
      if (n === 0) throw new RdbFormatError()
      const set = createSetData({ intset: n <= limits.setMaxIntsetEntries })
      set.hashtable = !set.intset
      const rules = {
        maxIntsetEntries: limits.setMaxIntsetEntries,
        listpack: format.listpackSets,
        maxListpackEntries: limits.setMaxListpackEntries,
        maxListpackValue: limits.setMaxListpackValue,
      }
      for (let i = 0; i < n; i++) {
        if (!addSetMember(set, r.string(), rules)) throw new RdbFormatError()
      }
      return set
    }
    case RDB_TYPE.SET_INTSET: {
      const values = decodeIntset(r.string())
      const set = buildSet(values.map(v => Buffer.from(v.toString())))
      set.intset = values.length <= limits.setMaxIntsetEntries
      set.hashtable = !set.intset
      return set
    }
    case RDB_TYPE.SET_LISTPACK: {
      const set = buildSet(decodeListpack(r.string()).map(elementBytes))
      set.hashtable = set.members.size > limits.setMaxListpackEntries
      return set
    }

    case RDB_TYPE.ZSET:
    case RDB_TYPE.ZSET_2: {
      const n = r.len()
      const pairs: RedisSortedSetMember[] = []
      for (let i = 0; i < n; i++) {
        const member = r.string()
        const score =
          type === RDB_TYPE.ZSET_2 ? r.binaryDouble() : r.textDouble()
        pairs.push({ member, score })
      }
      return buildZset(pairs, limits, format, true)
    }
    case RDB_TYPE.ZSET_ZIPLIST:
    case RDB_TYPE.ZSET_LISTPACK: {
      const blob = r.string()
      const elements =
        type === RDB_TYPE.ZSET_ZIPLIST
          ? decodeZiplist(blob)
          : decodeListpack(blob)
      if (elements.length % 2 !== 0) throw new RdbFormatError()
      const pairs: RedisSortedSetMember[] = []
      for (let i = 0; i < elements.length; i += 2) {
        const score = elements[i + 1]
        pairs.push({
          member: elementBytes(elements[i]),
          score:
            typeof score === 'bigint' ? Number(score) : parseDoubleText(score),
        })
      }
      return buildZset(pairs, limits, format, false)
    }

    case RDB_TYPE.HASH: {
      const n = r.len()
      const fields: RedisHashField[] = []
      for (let i = 0; i < n; i++) {
        fields.push({ field: r.string(), value: r.string() })
      }
      return buildHash(fields, limits)
    }
    case RDB_TYPE.HASH_ZIPMAP:
      return buildHash(pairsOf(decodeZipmap(r.string())), limits)
    case RDB_TYPE.HASH_ZIPLIST:
      return buildHash(
        pairsOf(decodeZiplist(r.string()).map(elementBytes)),
        limits,
        true,
      )
    case RDB_TYPE.HASH_LISTPACK:
      return buildHash(
        pairsOf(decodeListpack(r.string()).map(elementBytes)),
        limits,
        true,
      )
    case RDB_TYPE.HASH_LISTPACK_EX: {
      r.millis() // the registered deadline: real servers read the first field's
      const elements = decodeListpack(r.string())
      if (elements.length % 3 !== 0) throw new RdbFormatError()
      const fields: RedisHashField[] = []
      for (let i = 0; i < elements.length; i += 3) {
        const ttl = elements[i + 2]
        if (typeof ttl !== 'bigint' || ttl < 0n) throw new RdbFormatError()
        fields.push({
          field: elementBytes(elements[i]),
          value: elementBytes(elements[i + 1]),
          expiresAt: ttl === 0n ? undefined : exactInt64(ttl),
        })
      }
      return asListpackex(buildHash(fields, limits, true))
    }
    case RDB_TYPE.HASH_METADATA: {
      const minExpire = r.millis()
      const n = r.len()
      const fields: RedisHashField[] = []
      for (let i = 0; i < n; i++) {
        const ttl = r.bigLen()
        const field = r.string()
        const value = r.string()
        fields.push({
          field,
          value,
          expiresAt: ttl === 0n ? undefined : exactInt64(minExpire + ttl - 1n),
        })
      }
      const hash = buildHash(fields, limits)
      if (hash.encoding === 'hashtable') return hash
      const ordered: RedisHashData = {
        type: 'hash',
        fields: new Map(),
        encoding: 'listpackex',
      }
      for (const field of fields) placeHashField(ordered, field)
      return asListpackex(ordered)
    }
    case RDB_TYPE.VALKEY_HASH_2: {
      const n = r.len()
      const fields: RedisHashField[] = []
      for (let i = 0; i < n; i++) {
        const field = r.string()
        const value = r.string()
        const expiry = r.millis()
        if (expiry < -1n) throw new RdbFormatError()
        fields.push({
          field,
          value,
          expiresAt: expiry === -1n ? undefined : exactInt64(expiry),
        })
      }
      // A field TTL needs a hashtable, so this type always loads as one.
      return { ...buildHash(fields, limits), encoding: 'hashtable' }
    }

    case RDB_TYPE.STREAM_LISTPACKS:
    case RDB_TYPE.STREAM_LISTPACKS_2:
    case RDB_TYPE.STREAM_LISTPACKS_3:
      return loadStream(
        r,
        format,
        type === RDB_TYPE.STREAM_LISTPACKS_3
          ? 3
          : type === RDB_TYPE.STREAM_LISTPACKS_2
            ? 2
            : 1,
      )

    default:
      throw new RdbFormatError()
  }
}

function pairsOf(elements: readonly Buffer[]): RedisHashField[] {
  if (elements.length % 2 !== 0) throw new RdbFormatError()
  const fields: RedisHashField[] = []
  for (let i = 0; i < elements.length; i += 2) {
    fields.push({ field: elements[i], value: elements[i + 1] })
  }
  return fields
}

function buildList(
  values: Buffer[],
  rules: ListEncodingRules,
  nodes?: RedisListNode[],
): RedisListData {
  if (values.length === 0) throw new RdbFormatError()
  return builtList(values, rules, nodes)
}

function listRules(
  format: RdbFormat,
  limits: EncodingLimits,
): ListEncodingRules {
  return {
    listpack: format.listpackSets,
    maxListpackSize: limits.listMaxListpackSize,
    plainLargeElements: format.plainLargeListElements,
  }
}

function buildSet(members: readonly Buffer[]): RedisSetData {
  if (members.length === 0) throw new RdbFormatError()
  const map = new Map<string, Buffer>()
  for (const member of members) {
    const hex = member.toString('hex')
    if (map.has(hex)) throw new RdbFormatError()
    map.set(hex, member)
  }
  return { type: 'set', members: map, intset: false }
}

/**
 * A sorted set as `rdbLoadObject()` leaves it: a loaded skiplist becomes a
 * listpack when it fits both limits; a loaded listpack stays one unless it
 * holds more entries than `zset-max-listpack-entries`. From 7.0 a skiplist's
 * -0 becomes 0 on the way into a listpack, which stores it as an integer.
 */
function buildZset(
  pairs: readonly RedisSortedSetMember[],
  limits: EncodingLimits,
  format: RdbFormat,
  fromSkiplist: boolean,
): RedisSortedSetData {
  if (pairs.length === 0) throw new RdbFormatError()
  const members = new Map<string, RedisSortedSetMember>()
  let longest = 0
  for (const { member, score } of pairs) {
    if (Number.isNaN(score)) throw new RdbFormatError()
    const hex = member.toString('hex')
    if (members.has(hex)) throw new RdbFormatError()
    members.set(hex, { member, score })
    longest = Math.max(longest, member.length)
  }
  const tooMany = members.size > limits.zsetMaxListpackEntries
  const tooLong = fromSkiplist && longest > limits.zsetMaxListpackValue
  const encoding = tooMany || tooLong ? 'skiplist' : 'listpack'
  if (fromSkiplist && encoding === 'listpack' && format.listpacks) {
    for (const [hex, { member, score }] of members) {
      if (Object.is(score, -0)) members.set(hex, { member, score: 0 })
    }
  }
  return { type: 'zset', members, encoding }
}

/**
 * A hash as `rdbLoadObject()` leaves it: a hashtable when it holds more
 * entries than `hash-max-listpack-entries`, or a field or value longer than
 * `hash-max-listpack-value` in a payload that is not already a listpack.
 */
function buildHash(
  fields: readonly RedisHashField[],
  limits: EncodingLimits,
  fromListpack = false,
): RedisHashData {
  if (fields.length === 0) throw new RdbFormatError()
  const map = new Map<string, RedisHashField>()
  for (const field of fields) {
    const hex = field.field.toString('hex')
    if (map.has(hex)) throw new RdbFormatError()
    map.set(hex, field)
  }
  const converts =
    map.size > limits.hashMaxListpackEntries ||
    (!fromListpack &&
      fields.some(
        ({ field, value }) =>
          field.length > limits.hashMaxListpackValue ||
          value.length > limits.hashMaxListpackValue,
      ))
  return {
    type: 'hash',
    fields: map,
    encoding: converts ? 'hashtable' : 'listpack',
  }
}

/**
 * A small hash loaded from a type with field TTLs is a listpackex, with or
 * without any, and RESTORE registers the deadline of its first field.
 */
function asListpackex(hash: RedisHashData): RedisHashData {
  if (hash.encoding === 'hashtable') return hash
  return {
    ...hash,
    encoding: 'listpackex',
    minExpire: firstHashFieldExpiry(hash),
  }
}

function asInt(element: PackedElement | undefined): bigint {
  if (typeof element !== 'bigint') throw new RdbFormatError()
  return element
}

function loadStream(
  r: RdbReader,
  format: RdbFormat,
  version: 1 | 2 | 3,
): RedisStreamData {
  const entries: RedisStreamEntry[] = []
  const nodes: RedisStreamNode[] = []
  const nodeCount = r.len()
  for (let n = 0; n < nodeCount; n++) {
    const master = readStreamId(r.string())
    const packed = r.string()
    const lp = decodeListpack(packed)
    if (lp.length === 0) throw new RdbFormatError()
    const masterFieldCount = Number(asInt(lp[2]))
    const masterFields = lp.slice(3, 3 + masterFieldCount).map(elementBytes)
    if (masterFields.length !== masterFieldCount) throw new RdbFormatError()
    let i = 3 + masterFieldCount
    if (asInt(lp[i]) !== 0n) throw new RdbFormatError()
    i += 1
    const node: RedisStreamNode = {
      masterId: master,
      masterFields,
      lastId: master,
      entries: 0,
      deleted: 0,
      bytes: packed.length,
    }
    nodes.push(node)
    while (i < lp.length) {
      const flags = Number(asInt(lp[i]))
      const id: StreamId = {
        ms: BigInt.asUintN(64, master.ms + asInt(lp[i + 1])),
        seq: BigInt.asUintN(64, master.seq + asInt(lp[i + 2])),
      }
      i += 3
      const fields: Buffer[] = []
      if (flags & STREAM_ITEM_FLAG_SAMEFIELDS) {
        for (const field of masterFields) {
          if (i >= lp.length) throw new RdbFormatError()
          fields.push(field, elementBytes(lp[i++]))
        }
      } else {
        const pairs = Number(asInt(lp[i++]))
        for (let p = 0; p < pairs; p++) {
          if (i + 1 >= lp.length) throw new RdbFormatError()
          fields.push(elementBytes(lp[i]), elementBytes(lp[i + 1]))
          i += 2
        }
      }
      asInt(lp[i++]) // lp-count
      node.lastId = id
      if (flags & STREAM_ITEM_FLAG_DELETED) {
        node.deleted += 1
        continue
      }
      node.entries += 1
      entries.push({ id, fields })
    }
  }

  const length = r.len()
  if (length !== entries.length) throw new RdbFormatError()
  const lastId: StreamId = { ms: r.bigLen(), seq: r.bigLen() }
  let maxDeletedEntryId: StreamId = { ms: 0n, seq: 0n }
  let entriesAdded = BigInt(length)
  if (version >= 2) {
    r.bigLen() // first_id, recomputed from the entries
    r.bigLen()
    maxDeletedEntryId = { ms: r.bigLen(), seq: r.bigLen() }
    entriesAdded = r.bigLen()
  }

  const stream: RedisStreamData = {
    type: 'stream',
    entries,
    nodes,
    lastId,
    entriesAdded,
    maxDeletedEntryId,
    groups: new Map(),
  }

  const groupCount = r.len()
  for (let g = 0; g < groupCount; g++) {
    const name = r.string()
    const lastDeliveredId: StreamId = { ms: r.bigLen(), seq: r.bigLen() }
    let entriesRead: bigint | null
    if (version >= 2) {
      const raw = BigInt.asIntN(64, r.bigLen())
      entriesRead = raw < 0n ? null : raw
    } else {
      // Pre-7.0 payloads carry no counter: `rdbLoadObject()` estimates it.
      entriesRead = streamEstimateEntriesRead(
        stream,
        lastDeliveredId,
        format.streamLag,
      )
    }
    const pending = new Map<string, RedisStreamPendingEntry>()
    const pelCount = r.len()
    for (let p = 0; p < pelCount; p++) {
      const id = readStreamId(Buffer.from(r.bytes(16)))
      const deliveredAt = Number(r.millis())
      const deliveryCount = exactInt64(BigInt.asIntN(64, r.bigLen()))
      pending.set(streamIdKey(id), {
        id,
        consumerId: '',
        deliveredAt,
        deliveryCount,
      })
    }
    const consumers = new Map<string, RedisStreamConsumer>()
    const consumerCount = r.len()
    for (let c = 0; c < consumerCount; c++) {
      const consumerName = r.string()
      const consumerId = consumerName.toString('hex')
      const seenAt = Number(r.millis())
      const activeAt = version >= 3 ? Number(r.millis()) : seenAt
      consumers.set(consumerId, {
        name: consumerName,
        seenAt,
        activeAt: activeAt < 0 ? null : activeAt,
      })
      const owned = r.len()
      for (let p = 0; p < owned; p++) {
        const id = readStreamId(Buffer.from(r.bytes(16)))
        const entry = pending.get(streamIdKey(id))
        if (!entry) throw new RdbFormatError()
        entry.consumerId = consumerId
      }
    }
    for (const entry of pending.values()) {
      if (entry.consumerId === '') throw new RdbFormatError()
    }
    const group: RedisStreamConsumerGroup = {
      name,
      lastDeliveredId,
      entriesRead,
      consumers,
      pending,
    }
    stream.groups.set(name.toString('hex'), group)
  }
  return stream
}

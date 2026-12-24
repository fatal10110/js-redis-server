import type { Int64 } from '../core/int64'

export type RedisDataTypeName =
  'string' | 'hash' | 'list' | 'set' | 'zset' | 'stream' | 'vectorset'

export type RedisStringData = {
  type: 'string'
  value: Buffer
  /**
   * How a command that does not store its value like SET left it: `raw` (an
   * edited string) or `embstr` (text, even if it reads as an integer). Absent
   * when the value decides; read it through `stringEncoding()`.
   */
  encoding?: 'embstr' | 'raw'
  /** An integer object of the key's own, where SET would share one (COPY). */
  unshared?: boolean
  /**
   * The EXEC whose queue still holds the object, as the argument it was
   * written from (OBJECT REFCOUNT). It means nothing once that EXEC is done.
   */
  heldBy?: QueueReference
}

export type QueueReference = {
  /** {@link RedisClientSession.runningTransaction} of the writer. */
  transaction: symbol
  /** Whether the object can take a deadline without being made anew. */
  expireRoom: boolean
}

/** How a real server would hold a hash (`hash-encoding.ts`, #657). */
export type HashEncoding = 'listpack' | 'listpackex' | 'hashtable'

export type RedisHashData = {
  type: 'hash'
  fields: Map<string, RedisHashField>
  /**
   * Whether a real server would hold this hash as a listpack (a ziplist on
   * 6.2), a listpackex (Redis 7.4+, once a field TTL command ran on it) or a
   * hashtable; absent means listpack. Kept by the helpers in
   * `hash-encoding.ts`. A listpackex keeps `fields` in its own order: soonest
   * expiry first, fields without a TTL last (#734).
   */
  encoding?: HashEncoding
  /**
   * The earliest field deadline a real server has registered for a listpackex,
   * which DUMP writes. It can lag behind the fields: read it through
   * `hashMinExpire()`.
   */
  minExpire?: Int64
}

export type RedisHashField = {
  field: Buffer
  value: Buffer
  expiresAt?: Int64
}

export type RedisListData = {
  type: 'list'
  values: Buffer[]
  /**
   * Whether a real server would hold this list as a quicklist rather than one
   * listpack. Kept, with `nodes`, by the helpers in `list-encoding.ts`.
   */
  quicklist?: boolean
  /**
   * The quicklist's nodes in order (a listpack is one), from Redis 7.2 on:
   * whether a shrinking list becomes a listpack again depends on them.
   */
  nodes?: RedisListNode[]
}

/** One node of a list: how many elements it holds, and its size. */
export type RedisListNode = {
  count: number
  bytes: number
  /** Holds one large element as it is, outside any listpack. */
  plain?: boolean
}

export type RedisSetData = {
  type: 'set'
  /**
   * Members in the order real Redis stores them (#504): ascending by value
   * while `intset` is true, insertion order otherwise. Mutate them through
   * the helpers in `set-encoding.ts`, which keep that order.
   */
  members: Map<string, Buffer>
  /** Whether a real server would hold this set as an intset. */
  intset?: boolean
  /**
   * Whether a real server would hold this set as a hashtable (#657). A set
   * that is neither an intset nor a hashtable is a listpack.
   */
  hashtable?: boolean
}

/** How a real server would hold a sorted set (`zset-encoding.ts`, #512). */
export type ZsetEncoding = 'listpack' | 'skiplist'

export type RedisSortedSetData = {
  type: 'zset'
  members: Map<string, RedisSortedSetMember>
  /**
   * Whether a real server would hold this set as a listpack (a ziplist on
   * 6.2) or a skiplist; absent means listpack. Kept by the helpers in
   * `zset-encoding.ts`.
   */
  encoding?: ZsetEncoding
}

export type RedisSortedSetMember = {
  member: Buffer
  score: number
}

export type StreamId = {
  ms: bigint
  seq: bigint
}

export type RedisStreamEntry = {
  id: StreamId
  // Flat [field1, value1, field2, value2, ...], as Redis stores and replies.
  fields: Buffer[]
}

export type RedisStreamConsumer = {
  name: Buffer
  seenAt: number
  activeAt: number | null
  /**
   * Created by a read or claim that gave it no entry, which real Redis does
   * not propagate: the replicas learn of it with its first entry.
   */
  unpropagated?: boolean
}

export type RedisStreamPendingEntry = {
  id: StreamId
  consumerId: string
  deliveredAt: number
  deliveryCount: Int64
}

export type RedisStreamConsumerGroup = {
  name: Buffer
  lastDeliveredId: StreamId
  // The group's logical read counter (int64 in real Redis); null is unknown.
  entriesRead: bigint | null
  /**
   * The counter the replicas hold, once a read left it behind: before Redis
   * 7.4 and Valkey 8.0 a delivery is propagated without its counter. Absent
   * where they hold `entriesRead`, and on a replica.
   */
  replicaEntriesRead?: bigint | null
  consumers: Map<string, RedisStreamConsumer>
  pending: Map<string, RedisStreamPendingEntry>
}

/** One listpack node of a stream, as a real server lays its entries out. */
export type RedisStreamNode = {
  // The node's first entry: later ones are encoded relative to it.
  masterId: StreamId
  masterFields: Buffer[]
  // The last entry ever added to the node, deleted or not.
  lastId: StreamId
  // Live entries, and deleted ones still taking up room in the node.
  entries: number
  deleted: number
  // Size of the listpack.
  bytes: number
}

export type RedisStreamData = {
  type: 'stream'
  // Entries kept in ascending id order (append-only; ids are monotonic).
  entries: RedisStreamEntry[]
  // Node layout of `entries`, for `~` trimming; read it through
  // `streamNodes()`, which builds a missing one.
  nodes?: RedisStreamNode[]
  // Highest id ever added; drives `*` / `ms-*` id generation. 0-0 when empty.
  lastId: StreamId
  entriesAdded: bigint
  maxDeletedEntryId: StreamId
  groups: Map<string, RedisStreamConsumerGroup>
}

/** How a vector set stores its vectors, as VINFO names it. */
export type VectorQuantization = 'f32' | 'int8' | 'bin'

export type RedisVectorSetElement = {
  element: Buffer
  /** A new one each time the element is added or its vector replaced. */
  nodeId: number
  /** The normalized vector as VEMB RAW replies it: floats, int8 or bits. */
  vector: Buffer
  /** The length the vector had, 1 for a zero vector. */
  l2: number
  /** int8 only: the magnitude 127 stands for. */
  range: number
  /** Kept as given; VSETATTR and VADD never check that it is JSON. */
  attributes?: Buffer
}

/** A vector set, the data type of Redis 8's vectorset module (#347). */
export type RedisVectorSetData = {
  type: 'vectorset'
  /** Numbers the vector sets the server created, from 0. */
  uid: number
  quantization: VectorQuantization
  /** The HNSW M; there is no graph, but it bounds what VLINKS replies. */
  m: number
  dim: number
  /** The dimension of the vectors VADD takes with REDUCE; 0 without. */
  inputDim: number
  lastNodeId: number
  // The element last added, or whose vector was last replaced, is last.
  elements: Map<string, RedisVectorSetElement>
}

export type RedisDataValue =
  | RedisStringData
  | RedisHashData
  | RedisListData
  | RedisSetData
  | RedisSortedSetData
  | RedisStreamData
  | RedisVectorSetData

/**
 * A stored value as a reader sees it: every container and property is
 * read-only, at any depth. TypeScript cannot say the same of a Buffer, so that
 * part is a rule: the bytes of a stored Buffer are never changed in place. A
 * writer stores a new Buffer, and a reply may hold the old one until it is
 * encoded (at EXEC, for a queued command).
 */
export type StoredView<T> = T extends Buffer
  ? T
  : T extends Map<infer K, infer V>
    ? ReadonlyMap<K, StoredView<V>>
    : T extends (infer I)[]
      ? readonly StoredView<I>[]
      : { readonly [P in keyof T]: StoredView<T[P]> }

export function cloneRedisDataValue(
  value: StoredView<RedisDataValue>,
): RedisDataValue {
  switch (value.type) {
    case 'string':
      return {
        type: 'string',
        value: Buffer.from(value.value),
        ...(value.encoding && { encoding: value.encoding }),
        ...(value.unshared && { unshared: true }),
        ...(value.heldBy && { heldBy: value.heldBy }),
      }
    case 'hash':
      return {
        type: 'hash',
        fields: new Map(
          Array.from(value.fields, ([id, field]) => [
            id,
            {
              field: Buffer.from(field.field),
              value: Buffer.from(field.value),
              expiresAt: field.expiresAt,
            },
          ]),
        ),
        encoding: value.encoding,
        minExpire: value.minExpire,
      }
    case 'list':
      return {
        type: 'list',
        values: value.values.map(item => Buffer.from(item)),
        ...(value.quicklist && { quicklist: true }),
        ...(value.nodes && { nodes: value.nodes.map(node => ({ ...node })) }),
      }
    case 'set':
      return {
        type: 'set',
        members: new Map(
          Array.from(value.members, ([id, member]) => [
            id,
            Buffer.from(member),
          ]),
        ),
        intset: value.intset,
        hashtable: value.hashtable,
      }
    case 'zset':
      return {
        type: 'zset',
        members: new Map(
          Array.from(value.members, ([id, member]) => [
            id,
            {
              member: Buffer.from(member.member),
              score: member.score,
            },
          ]),
        ),
        encoding: value.encoding,
      }
    case 'stream':
      return {
        type: 'stream',
        entries: value.entries.map(entry => ({
          id: { ms: entry.id.ms, seq: entry.id.seq },
          fields: entry.fields.map(part => Buffer.from(part)),
        })),
        ...(value.nodes && {
          nodes: value.nodes.map(node => ({
            ...node,
            masterId: { ms: node.masterId.ms, seq: node.masterId.seq },
            masterFields: node.masterFields.map(field => Buffer.from(field)),
            lastId: { ms: node.lastId.ms, seq: node.lastId.seq },
          })),
        }),
        lastId: { ms: value.lastId.ms, seq: value.lastId.seq },
        entriesAdded: value.entriesAdded,
        maxDeletedEntryId: {
          ms: value.maxDeletedEntryId.ms,
          seq: value.maxDeletedEntryId.seq,
        },
        groups: new Map(
          Array.from(value.groups, ([id, group]) => [
            id,
            {
              name: Buffer.from(group.name),
              lastDeliveredId: {
                ms: group.lastDeliveredId.ms,
                seq: group.lastDeliveredId.seq,
              },
              entriesRead: group.entriesRead,
              ...(group.replicaEntriesRead !== undefined && {
                replicaEntriesRead: group.replicaEntriesRead,
              }),
              consumers: new Map(
                Array.from(group.consumers, ([consumerId, consumer]) => [
                  consumerId,
                  {
                    name: Buffer.from(consumer.name),
                    seenAt: consumer.seenAt,
                    activeAt: consumer.activeAt,
                    ...(consumer.unpropagated && { unpropagated: true }),
                  },
                ]),
              ),
              pending: new Map(
                Array.from(group.pending, ([pendingId, pending]) => [
                  pendingId,
                  {
                    id: { ms: pending.id.ms, seq: pending.id.seq },
                    consumerId: pending.consumerId,
                    deliveredAt: pending.deliveredAt,
                    deliveryCount: pending.deliveryCount,
                  },
                ]),
              ),
            },
          ]),
        ),
      }
    case 'vectorset':
      return {
        ...value,
        elements: new Map(
          Array.from(value.elements, ([id, element]) => [
            id,
            {
              ...element,
              element: Buffer.from(element.element),
              vector: Buffer.from(element.vector),
              ...(element.attributes && {
                attributes: Buffer.from(element.attributes),
              }),
            },
          ]),
        ),
      }
  }
}

export function createStringData(
  value: Buffer,
  encoding?: RedisStringData['encoding'],
): RedisStringData {
  return {
    type: 'string',
    value: Buffer.from(value),
    ...(encoding && { encoding }),
  }
}

export function createHashData(): RedisHashData {
  return { type: 'hash', fields: new Map() }
}

export function createListData(): RedisListData {
  return { type: 'list', values: [] }
}

/**
 * An empty set. `intset: true` gives what `createIntsetObject()` does in
 * Redis, an empty intset the first non-integer member converts away.
 */
export function createSetData(
  options: { intset?: boolean } = {},
): RedisSetData {
  return { type: 'set', members: new Map(), intset: options.intset ?? false }
}

export function createSortedSetData(): RedisSortedSetData {
  return { type: 'zset', members: new Map() }
}

export function createStreamData(): RedisStreamData {
  return {
    type: 'stream',
    entries: [],
    lastId: { ms: 0n, seq: 0n },
    entriesAdded: 0n,
    maxDeletedEntryId: { ms: 0n, seq: 0n },
    groups: new Map(),
  }
}

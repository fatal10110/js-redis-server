import type { RedisCluster } from './cluster-server'
import { encodingRules } from './commands/encoding-rules'
import { RedisDatabase, type RedisServerState } from './state'
import type { EncodingRules } from './state/replica-replay'

/**
 * Public seeding contract for {@link RedisMock}. Callers describe data with
 * plain keys/types/values (plus optional `ttlMs` and `db`); the mock owns the
 * conversion into the internal {@link RedisDataValue} representation and the
 * placement onto the right database (and, in cluster mode, the right node).
 *
 * An entry replaces its key, value and TTL, whatever the key held: seeding the
 * same entries again gives the same state. In one batch the last entry for a
 * key wins, and an empty collection leaves no key, as Redis has none. A batch
 * with an invalid entry is rejected before any of it is written.
 *
 * Streams are intentionally not seedable yet — their public entry shape (entry
 * ids, fields, consumer groups) is not finalized, and exposing the internal
 * stream state would leak implementation details.
 */
export type SeedEntry =
  | {
      key: string
      type: 'string'
      value: string | number
      ttlMs?: number
      db?: number
    }
  | {
      key: string
      type: 'hash'
      value: Record<string, string | number>
      ttlMs?: number
      db?: number
    }
  | {
      key: string
      type: 'list'
      value: (string | number)[]
      ttlMs?: number
      db?: number
    }
  | {
      key: string
      type: 'set'
      value: (string | number)[]
      ttlMs?: number
      db?: number
    }
  | {
      key: string
      type: 'zset'
      value: Record<string, number>
      ttlMs?: number
      db?: number
    }

/** An entry checked and converted, so that writing it cannot fail. */
type PlannedEntry = {
  key: Buffer
  db: RedisDatabase
  ttlMs?: number
  /**
   * Stores the entry's value under its key in an empty database, encoded by
   * `encoding`.
   */
  store: (db: RedisDatabase, encoding: EncodingRules) => void
}

function invalidValue(entry: SeedEntry, expected: string): Error {
  return new Error(
    `Invalid ${entry.type} value for key "${entry.key}": expected ${expected}`,
  )
}

function isScalar(value: unknown): value is string | number {
  return typeof value === 'string' || typeof value === 'number'
}

function toBuffer(value: string | number): Buffer {
  return Buffer.from(String(value))
}

function keyBuffer(entry: SeedEntry): Buffer {
  const key: unknown = entry.key
  if (typeof key !== 'string') {
    throw new Error(`Invalid seed key ${String(key)}: expected a string`)
  }
  return Buffer.from(key)
}

/** The items of a list or set entry. */
function parseItems(entry: SeedEntry & { type: 'list' | 'set' }): Buffer[] {
  const items: unknown = entry.value
  if (!Array.isArray(items) || !items.every(isScalar)) {
    throw invalidValue(entry, 'an array of strings and numbers')
  }
  return items.map(toBuffer)
}

/** The `[name, value]` pairs of a hash or zset entry. */
function parsePairs(
  entry: SeedEntry & { type: 'hash' | 'zset' },
): [string, unknown][] {
  const value: unknown = entry.value
  // An array or a Map has no such pairs: `Object.entries` would misread it.
  if (typeof value !== 'object' || value === null || Symbol.iterator in value) {
    throw invalidValue(entry, 'a plain object')
  }
  return Object.entries(value)
}

/** Checks the entry's value against its type; the result stores it. */
function planValue(entry: SeedEntry, key: Buffer): PlannedEntry['store'] {
  switch (entry.type) {
    case 'string': {
      if (!isScalar(entry.value)) {
        throw invalidValue(entry, 'a string or a number')
      }
      const value = toBuffer(entry.value)
      return db => db.setString(key, value)
    }
    case 'hash': {
      // Seeded like `HSET key ...pairs`, so a large one is a hashtable (#657).
      const pairs = parsePairs(entry).map(([field, value]) => {
        if (!isScalar(value)) {
          throw invalidValue(entry, `a string or a number in field "${field}"`)
        }
        return { field: Buffer.from(field), value: toBuffer(value) }
      })
      return (db, encoding) => {
        const rules = encoding.hash
        db.updateHash(key, hash => {
          hash.prepareForAdd(pairs, rules)
          for (const { field, value } of pairs) {
            hash.setField(field, value, {}, rules)
          }
        })
      }
    }
    case 'list': {
      const items = parseItems(entry)
      return (db, encoding) => {
        db.updateList(key, list => {
          list.pushRight(items, encoding.list)
        })
      }
    }
    case 'set': {
      // Seeded like `SADD key ...members`, so an integer set is an intset.
      const members = parseItems(entry)
      return (db, encoding) => {
        if (members.length === 0) return
        const rules = encoding.set
        db.updateSet(key, set => {
          set.prepareForAdd(members[0], members.length, rules)
          for (const member of members) {
            set.addMember(member, rules)
          }
        })
      }
    }
    case 'zset': {
      // Seeded like `ZADD key ...pairs`, so a large one is a skiplist (#512).
      const pairs = parsePairs(entry).map(([member, score]) => {
        if (typeof score !== 'number' || Number.isNaN(score)) {
          throw new Error(
            `Invalid zset score ${String(score)} for member "${member}" of key "${entry.key}"`,
          )
        }
        return { member: Buffer.from(member), score }
      })
      return (db, encoding) => {
        if (pairs.length === 0) return
        const rules = encoding.zset
        db.updateSortedSet(key, zset => {
          zset.prepareForAdd(
            pairs.map(({ member }) => member),
            rules,
          )
          for (const { member, score } of pairs) {
            zset.addScore(member, score, rules)
          }
        })
      }
    }
    default: {
      const { type, key: name } = entry as { type: unknown; key: string }
      throw new Error(
        `Unsupported seed type "${String(type)}" for key "${name}"`,
      )
    }
  }
}

function planEntry(entry: SeedEntry, server: RedisServerState): PlannedEntry {
  const { ttlMs } = entry
  // Whole milliseconds, like PX, small enough for an exact deadline.
  if (
    ttlMs !== undefined &&
    !(ttlMs > 0 && Number.isSafeInteger(ttlMs + server.clock.now()))
  ) {
    throw new Error(`Invalid ttlMs ${ttlMs} for key "${entry.key}"`)
  }

  const key = keyBuffer(entry)
  return {
    key,
    db: server.getDatabase(entry.db ?? 0),
    ttlMs,
    store: planValue(entry, key),
  }
}

/** Writes a batch, all under one server turn so that no client sees half. */
function writeEntries(
  state: RedisServerState,
  entries: readonly PlannedEntry[],
): Promise<void> {
  return state.runInTurn(() => {
    for (const { key, db, ttlMs, store } of entries) {
      // Built aside, then stored whole: one write that replaces the key.
      const build = (encoding: EncodingRules) => {
        const scratch = new RedisDatabase(db.id, { clock: db.clock })
        store(scratch, encoding)
        return scratch.get(key)
      }
      const value = build(encodingRules(state))
      if (value === null) {
        db.delete(key)
        continue
      }
      db.set(key, value, {
        expiresAt: ttlMs === undefined ? undefined : state.clock.now() + ttlMs,
        expireEvent: true,
        onReplica: replica => build(replica.encodingRules()),
      })
    }
  })
}

export async function seedStandalone(
  state: RedisServerState,
  entries: readonly SeedEntry[],
): Promise<void> {
  await writeEntries(
    state,
    entries.map(entry => planEntry(entry, state)),
  )
}

/**
 * The minimal cluster shape `seedCluster` needs: a topology to slot keys and the
 * per-node `RedisServerState` to write into. Both the socket-backed
 * {@link RedisCluster} (`.nodes[].server`) and the TCP-free `buildClusterNodes`
 * product satisfy this structurally, so the in-memory ioredis mock can reuse the
 * same seeder.
 */
export type SeedClusterTarget = {
  topology: RedisCluster['topology']
  nodes: readonly { id: string; server: RedisServerState }[]
}

export async function seedCluster(
  cluster: SeedClusterTarget,
  entries: readonly SeedEntry[],
): Promise<void> {
  // The whole batch is planned before any node is written to.
  const batches = new Map<RedisServerState, PlannedEntry[]>()
  for (const entry of entries) {
    const slot = cluster.topology.calculateSlot(keyBuffer(entry))
    const owner = cluster.topology.getSlotOwner(slot)
    if (!owner) {
      throw new Error(
        `No master owns slot ${slot} for key "${entry.key}"; cannot seed`,
      )
    }

    const handle = cluster.nodes.find(node => node.id === owner.id)
    if (!handle) {
      throw new Error(`Missing node handle for slot owner ${owner.id}`)
    }

    const batch = batches.get(handle.server) ?? []
    batch.push(planEntry(entry, handle.server))
    batches.set(handle.server, batch)
  }

  // Writing into the master's keyspace fires mutation events that the
  // existing replication links propagate to replicas — no extra work here.
  await Promise.all(
    Array.from(batches, ([server, batch]) => writeEntries(server, batch)),
  )
}

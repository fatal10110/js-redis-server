// Data model for a database's keyspace. The storage and all of the behavior
// live on `RedisDatabase` (src/state/database.ts); these are just the shapes it
// stores. `KeyspaceMutationTracker` is internal to its private `update` — code
// outside goes through `updateHash`/`updateList`/..., which hand the mutator a
// `Tracked*` wrapper and do the marking for it.

import type { Int64 } from '../core/int64'
import type { RedisDataValue, RedisStringData } from './data-types'
import type { KeyAccess } from './key-access'
import type { ReplayStep, ReplicaValue } from './replica-replay'

export type ExpirationState =
  | { kind: 'missing' }
  | { kind: 'persistent' }
  | { kind: 'expires'; expiresAt: Int64 }

/**
 * What a client that meets a key or a hash field past its deadline does:
 * delete it, take it for missing but keep it, or see it like any other.
 */
export type ExpiryPolicy = 'delete' | 'keep' | 'ignore'

export type KeyspaceEntry = {
  key: Buffer
  value: RedisDataValue
  expiresAt?: Int64
}

export type SetOptions = {
  /** How a string is stored: {@link RedisStringData.encoding}. */
  encoding?: RedisStringData['encoding']
  /** The access data the key starts with (RESTORE's IDLETIME / FREQ). */
  access?: Partial<KeyAccess>
  expiresAt?: Int64
  keepTtl?: boolean
  /**
   * Follow the write with an `expire` mutation for `expiresAt`, as the SET
   * family does when it is given a TTL: real Redis' `setGenericCommand` runs
   * `setKey`, then `setExpire`, and notifies `set` then `expire` (#380).
   * Commands that only carry an existing TTL over to the key they write
   * (RENAME, MOVE, COPY) leave it unset — Redis announces no `expire` there.
   * Ignored without `expiresAt`, or with `keepTtl`.
   */
  expireEvent?: boolean
  /**
   * Whether the write announces the key as new (the `new` event, real
   * Redis' `dbAdd`). By default only a key that did not exist is: SET over
   * an existing key overwrites it (`dbOverwrite`). `true` for a destination
   * real Redis deletes and adds again (`dbDelete` + `dbAdd`: COPY ...
   * REPLACE, RENAME onto an existing key); `false` when the caller has
   * announced it already ({@link RedisDatabase.announceNew}).
   */
  announceNew?: boolean
  /**
   * Store the value without a `write` mutation: no WATCH is dirtied, no event
   * published and nothing replicated, though a created key still announces
   * `new`. For the one write real Redis makes this way, a string BITFIELD
   * creates or grows for operations that all FAIL (no `signalModifiedKey`,
   * `server.dirty` unchanged).
   */
  unsignalled?: boolean
  /**
   * Store the new value of an existing key with a `propagate` event alone: the
   * replicas get it, but no WATCH is dirtied and nothing published. For the
   * HyperLogLog conversions of PFDEBUG (`server.dirty++` without
   * `signalModifiedKey`).
   */
  propagateOnly?: boolean
  /** See {@link RedisMutationEvent.replicaEvents}. */
  replicaEvents?: readonly string[]
  /**
   * The value as a replica makes it under its own encoding limits, for one
   * whose encoding depends on them. Without it, or where it gives null, a
   * replica stores a copy of `value`.
   */
  onReplica?: ReplicaValue
}

export type KeyspaceMutationTracker = {
  // A WATCH-dirtying write: persists the value AND dirties a WATCH on the key.
  markChanged(): void
  // Persist the (possibly brand-new) value and announce it as a keyspace
  // notification without, on its own, dirtying a WATCH. Used for stream
  // consumer-group / last-id metadata changes, which real Redis notifies
  // (`notifyKeyspaceEvent`) but does not treat as touching a WATCH on the
  // stream key (`signalModifiedKey`). A brand-new key still dirties — coming
  // into existence is itself a write — so `RedisDatabase.update` emits a
  // notification-only `notify` event only for in-place changes to an
  // already-existing key.
  markCommitted(): void
  // An in-place change to an already-existing key that real Redis propagates
  // to its replicas without announcing it or dirtying a WATCH: stream
  // pending / last-delivered-id / consumer changes made by XACK, XREADGROUP,
  // XCLAIM and XAUTOCLAIM. `RedisDatabase.update` emits a replication-only
  // `propagate` event for it (as it also does for a `markCommitted` change to
  // an existing key).
  markPropagated(): void
  // The events a replica publishes for this change instead of its own name
  // (see `RedisMutationEvent.replicaEvents`); calls add up, and one without
  // events silences the change on the replicas.
  announceOnReplica(...events: string[]): void
  // One step of the change, for a replica to repeat on its own value under its
  // own encoding limits. A hash, list, set or zset records every step that
  // changes it, or its replicas lose track of the value; what real Redis does
  // on the master alone is left out.
  record(step: ReplayStep): void
}

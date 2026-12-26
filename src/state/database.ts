import type { CommandNotification } from '../core/command-definition'
import {
  cloneRedisDataValue,
  createHashData,
  createListData,
  createSetData,
  createSortedSetData,
  createStreamData,
  createStringData,
  type RedisDataValue,
  type RedisHashData,
  type RedisListData,
  type RedisSetData,
  type RedisSortedSetData,
  type RedisStreamData,
  type RedisVectorSetData,
  type StoredView,
} from './data-types'
import {
  ExpirationState,
  type ExpiryPolicy,
  KeyspaceEntry,
  type KeyspaceMutationTracker,
  SetOptions,
} from './keyspace'
import {
  type InvalidationPoint,
  RedisMutationBus,
  type RedisMutationEvent,
  RedisMutationListener,
  Unsubscribe,
} from './mutation-events'
import { ServerClock } from '../core/clock'
import { addInt64, type Int64 } from '../core/int64'
import { RandomSource } from '../core/random-source'
import { WrongTypeRedisError } from '../core/redis-error'
import { deleteHashField } from './hash-encoding'
import { accessed, newKeyAccess, type KeyAccess } from './key-access'
import { KeySignals, type KeySwap } from './key-signals'
import {
  elementCount,
  hasLimitedEncoding,
  type ReplayStep,
  type ReplicaContext,
  type ReplicaReplay,
} from './replica-replay'
import type { SignalOrder } from './signal-order'
import { embedsWithKey, hasExpireRoom, stringEncoding } from './string-encoding'
import {
  TrackedHashData,
  TrackedListData,
  TrackedSetData,
  TrackedSortedSetData,
  TrackedStreamData,
  TrackedVectorSetData,
} from './tracked-values'

/** An entry as the database holds it: `access` is for OBJECT IDLETIME / FREQ. */
export type StoredEntry = KeyspaceEntry & { access: KeyAccess }

/** The client a handle works for, as far as the database asks about it. */
export type OriginClient = {
  readonly attributes?: { readonly importSource?: boolean }
}

export class RedisDatabase {
  readonly mutations = new RedisMutationBus()
  private readonly readySignals = new KeySignals<OriginClient | undefined>()
  private readonly swapSignals = new KeySignals<KeySwap>()
  /**
   * The command this handle mutates on behalf of, stamped on every event it
   * emits as {@link RedisMutationEvent.command}. `undefined` on the database
   * itself; set only on a {@link withOrigin} view.
   */
  readonly origin: string | undefined = undefined
  /**
   * How the origin command's keyspace notifications differ from the default,
   * stamped on every event as {@link RedisMutationEvent.notification}; set
   * only on a {@link withOrigin} view of a command definition.
   */
  readonly originNotification: CommandNotification | undefined = undefined
  /**
   * The connection this handle mutates for, stamped on every event as
   * {@link RedisMutationEvent.client}; set only on a {@link withOrigin} view.
   */
  readonly originClient: OriginClient | undefined = undefined
  /**
   * Whether this handle's command looks its keys up for writing
   * (`lookupKeyWrite()`), which in import mode removes an expired key where a
   * read leaves it ({@link expiryPolicy}); set only on a {@link withOrigin}
   * view.
   */
  private readonly originWrites: boolean = false
  /**
   * Whether this handle's writes come from a script's `redis.call`, stamped
   * on every event as {@link RedisMutationEvent.viaScript}; set only on a
   * {@link withOrigin} view.
   */
  readonly originViaScript: boolean = false
  /**
   * Whether the replicas ignore this handle's writes, stamped on every event
   * as {@link RedisMutationEvent.unpropagated}; set only on an
   * {@link unpropagated} view.
   */
  readonly originUnpropagated: boolean = false
  /**
   * Where this handle's changes are signalled as modified, when not where
   * {@link signalOrders} has its event; set only on a {@link signalling} view.
   */
  readonly originSignal: SignalOrder | undefined = undefined
  /**
   * Whether the command announced the key it creates ({@link announceNew})
   * itself; set only on an {@link announcedNew} view.
   */
  private readonly originAnnouncedNew: boolean = false
  /**
   * The running EXEC whose queue holds the string this handle's command
   * stores ({@link RedisStringData.heldBy}); set only on a {@link withOrigin}
   * view.
   */
  private readonly originTransaction: symbol | undefined = undefined
  /**
   * The keys this handle's command missed ({@link announceKeyMiss}) and has
   * not put on an event yet ({@link RedisMutationEvent.missedKeys}); set only
   * on a {@link withOrigin} view, one list per command.
   */
  private readonly missedKeys: Buffer[] | undefined = undefined
  /**
   * The keys (ids) this handle's command has looked up, so that it counts as
   * one access however often it reads the key; one set per command. Without
   * it a lookup is no access: on the database itself, and for a command that
   * looks keys up with `LOOKUP_NOTOUCH`.
   */
  private readonly accessedKeys: Set<string> | undefined = undefined
  private readonly entries = new Map<string, StoredEntry>()
  /**
   * For each hash key that may hold a field with a TTL: a lower bound on its
   * earliest field deadline. Only a hash whose bound is due is ever scanned for
   * expired fields, so writes to a hash with no due field cost O(1) here.
   *
   * The bound may be too early, never too late. A write that sets a field TTL
   * lowers it (`noteHashFieldExpiry`); removing or extending a TTL leaves it
   * stale-early, and the next due scan then finds nothing and resets it to the
   * exact earliest deadline — or drops the key once no field has a TTL.
   */
  private readonly hashFieldExpiry = new Map<string, Int64>()
  /**
   * A lower bound on the earliest key deadline, absent when no key has one, so
   * a sweep with nothing due costs O(1) (#690). Like {@link hashFieldExpiry}
   * it may be too early, never too late: a write that sets a deadline lowers
   * it, and the next due sweep that finds nothing expired resets it. An
   * object, because a {@link withOrigin} view must not assign to `this`.
   */
  private readonly keyExpiry: { due?: Int64 } = {}

  /**
   * A replica's database: only its master expires a key or a hash field. Past
   * its deadline a key reads as missing and a field as absent, but both stay,
   * with nothing published, until the master's deletion arrives
   * ({@link applyReplicated}).
   */
  private isReplica: boolean
  /** Whether the server is in Valkey's import mode ({@link expiryPolicy}). */
  private readonly isImporting: () => boolean
  /** Whether expired hash fields are propagated as one HDEL, not one each. */
  private readonly expiresFieldsAtOnce: boolean
  /** Whether a string shares its object with its key (`embedsWithKey()`). */
  private readonly embedsKeys: boolean
  /** `signalOrders()` of the profile; an event it lacks is signalled first. */
  private readonly signalOrders: ReadonlyMap<string, SignalOrder>

  /** The server's clock, which every deadline here is read against. */
  readonly clock: ServerClock
  /** Decides whether an access raises a key's LFU counter. */
  private readonly random: RandomSource

  constructor(
    public readonly id: number,
    options: {
      clock?: ServerClock
      replica?: boolean
      isImporting?: () => boolean
      expiresFieldsAtOnce?: boolean
      embedsKeys?: boolean
      signalOrders?: ReadonlyMap<string, SignalOrder>
      random?: RandomSource
    } = {},
  ) {
    this.clock = options.clock ?? new ServerClock()
    this.random = options.random ?? new RandomSource()
    this.isReplica = options.replica ?? false
    this.isImporting = options.isImporting ?? (() => false)
    this.expiresFieldsAtOnce = options.expiresFieldsAtOnce ?? false
    this.embedsKeys = options.embedsKeys ?? false
    this.signalOrders = options.signalOrders ?? new Map()
  }

  /**
   * A handle onto this same database whose mutation events carry `command`
   * as their origin, so keyspace notifications can name them after it. The
   * executor hands every command such a view as `ctx.db`, passing its
   * definition; a bare string is an event name no definition changes.
   *
   * The name travels with the handle, not with the database: a command that
   * parks (BLPOP) and resumes — in any order relative to others — still
   * writes under its own name, and never lends it to another command writing
   * into the same database meanwhile (#444).
   *
   * `touch: false`: the command's lookups are no access to a key (OBJECT
   * IDLETIME / FREQ), as under CLIENT NO-TOUCH. `transaction`: the running
   * EXEC, for a command that stores an argument of its own. `writes`: see
   * {@link originWrites}.
   *
   * The view is a prototype link, not a copy: all state (`entries`,
   * `mutations`) is read through to this database, and only
   * `origin` is its own. RedisDatabase methods therefore must never assign a
   * field on `this` — the write would land on the view.
   */
  withOrigin(
    command: string | (CommandNotification & { readonly name: string }),
    client?: OriginClient,
    viaScript?: boolean,
    touch = true,
    transaction?: symbol,
    writes = true,
  ): RedisDatabase {
    const byName = typeof command === 'string'
    return Object.create(this, {
      origin: { value: byName ? command : command.name, enumerable: true },
      // Always defined, so a nested view never inherits another command's.
      originNotification: {
        value: byName ? undefined : command,
        enumerable: true,
      },
      originClient: { value: client ?? this.originClient, enumerable: true },
      originViaScript: {
        value: viaScript ?? this.originViaScript,
        enumerable: true,
      },
      originWrites: {
        value: byName ? this.originWrites : writes,
        enumerable: true,
      },
      originUnpropagated: { value: false, enumerable: true },
      originSignal: { value: undefined, enumerable: true },
      originAnnouncedNew: { value: false, enumerable: true },
      originTransaction: {
        value: byName ? this.originTransaction : transaction,
        enumerable: true,
      },
      // A view by event name is one more handle of the same command.
      missedKeys: { value: byName ? this.missedKeys : [], enumerable: true },
      accessedKeys: {
        value: byName ? this.accessedKeys : touch ? new Set() : undefined,
        enumerable: true,
      },
    }) as RedisDatabase
  }

  /** This handle with every key lookup for reading, or for writing. */
  lookingUp(purpose: 'read' | 'write'): RedisDatabase {
    return Object.create(this, {
      originWrites: { value: purpose === 'write', enumerable: true },
    }) as RedisDatabase
  }

  /** This handle with its keys read as `client` finds them, or as no client. */
  seenBy(client: OriginClient | undefined): RedisDatabase {
    return Object.create(this, {
      originClient: { value: client, enumerable: true },
      originWrites: { value: false, enumerable: true },
    }) as RedisDatabase
  }

  /** This handle for writes that real Redis does not propagate. */
  unpropagated(): RedisDatabase {
    return Object.create(this, {
      originUnpropagated: { value: true, enumerable: true },
    }) as RedisDatabase
  }

  /**
   * This handle for writes that real Redis signals as modified in another
   * `order` than other writes published under the same event name.
   */
  signalling(order: SignalOrder): RedisDatabase {
    return Object.create(this, {
      originSignal: { value: order, enumerable: true },
    }) as RedisDatabase
  }

  /**
   * This handle for an `update*` of a key the command announced as `new`
   * already ({@link announceNew}), as {@link SetOptions.announceNew} for `set`.
   */
  announcedNew(): RedisDatabase {
    return Object.create(this, {
      originAnnouncedNew: { value: true, enumerable: true },
    }) as RedisDatabase
  }

  /**
   * Signal `key` as modified to client-side caching alone, where real Redis
   * does so apart from the events of the change; the invalidation of a later
   * event of the same command then finds no client left to tell.
   */
  signalTracking(key: Buffer): void {
    this.emit({ type: 'signal', database: this.id, key: Buffer.from(key) })
  }

  /**
   * The value of `key` as a private copy the caller may change. It costs a
   * full clone, so a command that only looks at the value uses {@link read}.
   */
  get(key: Buffer): RedisDataValue | null {
    const value = this.read(key)
    return value && cloneRedisDataValue(value)
  }

  /** {@link get} for a string: a copy, or null for any other type. */
  getString(key: Buffer): Buffer | null {
    const value = this.readString(key)
    return value && Buffer.from(value)
  }

  /**
   * The stored value of `key` itself, not a copy (#690). It is for looking
   * only: never write to it or to a Buffer in it (see {@link StoredView}), and
   * do not keep it past a write to the key or an `await`, since it changes
   * with the key.
   */
  read(key: Buffer): StoredView<RedisDataValue> | null {
    return this.getLiveEntry(key)?.value ?? null
  }

  /** {@link read} for a string; null for any other type. */
  readString(key: Buffer): Buffer | null {
    const value = this.read(key)
    return value?.type === 'string' ? value.value : null
  }

  readHash(key: Buffer): StoredView<RedisHashData> | null {
    return this.readTyped<RedisHashData>(key, 'hash')
  }

  readList(key: Buffer): StoredView<RedisListData> | null {
    return this.readTyped<RedisListData>(key, 'list')
  }

  readSet(key: Buffer): StoredView<RedisSetData> | null {
    return this.readTyped<RedisSetData>(key, 'set')
  }

  readSortedSet(key: Buffer): StoredView<RedisSortedSetData> | null {
    return this.readTyped<RedisSortedSetData>(key, 'zset')
  }

  readStream(key: Buffer): StoredView<RedisStreamData> | null {
    return this.readTyped<RedisStreamData>(key, 'stream')
  }

  readVectorSet(key: Buffer): StoredView<RedisVectorSetData> | null {
    return this.readTyped<RedisVectorSetData>(key, 'vectorset')
  }

  getType(key: Buffer): RedisDataValue['type'] | null {
    return this.getLiveEntry(key)?.value.type ?? null
  }

  /** When and how often `key` was used; null for a missing key. */
  getAccess(key: Buffer): KeyAccess | null {
    return this.getLiveEntry(key)?.access ?? null
  }

  set(
    key: Buffer,
    value: StoredView<RedisDataValue>,
    options?: SetOptions,
  ): void {
    // A key a command deletes and adds again is not looked up for writing.
    const existing = this.getLiveEntry(key, !options?.announceNew)
    const expiresAt = options?.keepTtl
      ? existing?.expiresAt
      : options?.expiresAt
    // A key overwritten in place keeps its access data (`dbSetValue()`); one
    // deleted and added again does not.
    const overwritten = options?.announceNew === undefined ? existing : null
    const entry: StoredEntry = {
      key: Buffer.from(key),
      value: cloneRedisDataValue(value),
      expiresAt,
      access: {
        ...(overwritten?.access ?? newKeyAccess(this.clock.now())),
        ...options?.access,
      },
    }
    this.accessedKeys?.add(keyId(key))
    // Where the object embeds its key, another key takes another object.
    if (this.embedsKeys) dropReference(entry, true)

    this.store(entry)
    // The new value is stored before the old deadline is removed.
    if (overwritten?.expiresAt !== undefined) this.settleEmbedding(entry, true)
    if (options?.announceNew ?? !existing) {
      const db = options?.unsignalled ? this.unpropagated() : this
      db.announceNew(entry.key)
    }
    if (options?.unsignalled) {
      return
    }
    if (options?.propagateOnly) {
      this.emitPropagate(entry)
      return
    }
    this.emitWrite(entry, {
      replicaEvents: options?.replicaEvents,
      wasEmptyHash: isEmptyHash(overwritten),
      replay: options?.onReplica && { kind: 'store', value: options.onReplica },
    })
    // No liveness check: a deadline already past is still announced, then
    // the key expires on its next access, exactly as in real Redis.
    if (options?.expireEvent && !options.keepTtl && expiresAt !== undefined) {
      this.emit({
        type: 'expire',
        database: this.id,
        key: entry.key,
        expiresAt,
      })
    }
  }

  private store(entry: StoredEntry): void {
    const id = keyId(entry.key)
    this.entries.set(id, entry)
    this.settleEmbedding(entry)
    if (entry.expiresAt !== undefined) this.noteKeyExpiry(entry.expiresAt)
    this.hashFieldExpiry.delete(id)
    if (entry.value.type === 'hash') {
      for (const field of entry.value.fields.values()) {
        if (field.expiresAt !== undefined) {
          this.noteHashFieldExpiry(id, field.expiresAt)
        }
      }
    }
  }

  /**
   * Where strings are embedded with their key, turn an `embstr` that does not
   * fit (any more) into a `raw` string. It never turns back.
   */
  private settleEmbedding(
    { key, value, expiresAt }: KeyspaceEntry,
    expires = expiresAt !== undefined,
  ): void {
    if (!this.embedsKeys || value.type !== 'string') return
    if (stringEncoding(value) !== 'embstr') return
    if (!embedsWithKey(key, value.value, expires)) value.encoding = 'raw'
  }

  /**
   * Apply a change of the master to this replica's database and publish what
   * real Redis' replica does: the events of the command the master propagated
   * ({@link RedisMutationEvent.replicaEvents}), under the replica's own
   * `notify-keyspace-events`. An expired key arrives as a DEL. A missed lookup
   * is published only when its command is propagated, with that command's first
   * event ({@link RedisMutationEvent.missedKeys}). Like the master's link of a
   * real replica, it sees keys past their deadline.
   *
   * @param replica the server of this database, whose own limits decide how a
   *   value is encoded.
   */
  applyReplicated(event: RedisMutationEvent, replica: ReplicaContext): void {
    if (event.unpropagated) return
    for (const key of event.missedKeys ?? []) {
      this.mutations.emit({ type: 'keymiss', database: this.id, key })
    }
    if (event.type === 'flush') {
      this.flush()
      return
    }

    const { key } = event
    const base = { database: this.id, key }
    const existing = this.entries.get(keyId(key))
    const origins: Pick<RedisMutationEvent, 'command' | 'notification'>[] =
      event.replicaEvents?.map(command => ({ command })) ?? [
        { command: event.command, notification: event.notification },
      ]
    switch (event.type) {
      case 'write':
      case 'propagate': {
        const { type, valueType, expiresAt } = event
        const value =
          (type === 'write' &&
            replayedValue(event, existing?.value, replica)) ||
          event.value
        dropUnpropagated(value)
        this.store({
          key,
          value,
          expiresAt,
          access: existing
            ? accessed(existing.access, true, this.clock.now(), this.random)
            : newKeyAccess(this.clock.now()),
        })
        const change = { ...base, value, valueType, expiresAt }
        if (type === 'write' && event.wasEmptyHash && !existing) {
          this.mutations.emit({ type: 'new', ...base })
        }
        if (type === 'write') {
          this.mutations.emit({
            type,
            ...change,
            ...origins.shift(),
            ...(!event.replicaEvents && signalOf(event)),
          })
        } else if (!event.replicaEvents) {
          return
        }
        for (const origin of origins) {
          this.mutations.emit({ type: 'notify', ...base, valueType, ...origin })
        }
        return
      }
      case 'notify': {
        // The commands of `replicaEvents` (SREM, HDEL) signal the key first.
        const signal: Pick<RedisMutationEvent, 'signal'> =
          event.signal && event.replicaEvents
            ? { signal: 'before' }
            : signalOf(event)
        for (const [index, origin] of origins.entries()) {
          this.mutations.emit({
            type: 'notify',
            ...base,
            valueType: event.valueType,
            ...origin,
            ...(index === 0 && signal),
          })
        }
        return
      }
      case 'signal':
        this.mutations.emit({ type: 'signal', ...base })
        return
      case 'delete':
      case 'evict':
        replica.lastDeleted = existing?.value
        if (!existing) return
        this.entries.delete(keyId(key))
        this.mutations.emit({
          type: 'delete',
          ...base,
          // An expired key's deletion is no command's own, and one with
          // `replicaEvents` is announced as DEL here ({@link handOver}).
          ...(event.type === 'delete' &&
            !event.replicaEvents && {
              notification: event.notification,
              ...signalOf(event),
            }),
        })
        return
      case 'expire':
        if (!existing) return
        existing.expiresAt = event.expiresAt
        this.noteKeyExpiry(event.expiresAt)
        this.settleEmbedding(existing)
        this.mutations.emit({
          type: 'expire',
          ...base,
          expiresAt: event.expiresAt,
        })
        return
      case 'persist':
        if (!existing) return
        delete existing.expiresAt
        this.mutations.emit({ type: 'persist', ...base })
        return
      case 'new':
        this.mutations.emit({ type: 'new', ...base })
        return
      case 'keymiss':
        return
    }
  }

  /**
   * Announce `key` as added to the database (`new`, real Redis' `dbAdd`)
   * ahead of the write that stores it. {@link set} and the `update*`
   * wrappers do this themselves for a key they create; a command calls it
   * directly only where real Redis adds the key before announcing anything
   * else: RENAME and MOVE publish `new` for the destination before
   * `rename_from` / `move_from` for the source, and SMOVE before it signals
   * the source as modified.
   */
  announceNew(key: Buffer): void {
    this.emit({ type: 'new', database: this.id, key: Buffer.from(key) })
  }

  /**
   * Announce a read lookup of `key` that found nothing (`keymiss`, real
   * Redis' `lookupKeyRead` miss). The executor calls it for the keys a
   * command reads (see `readLookupKeys`). `replayed`: the replicas miss it
   * too if the command is propagated ({@link RedisMutationEvent.missedKeys}).
   */
  announceKeyMiss(key: Buffer, replayed = false): void {
    if (replayed) this.missedKeys?.push(Buffer.from(key))
    this.emit({ type: 'keymiss', database: this.id, key: Buffer.from(key) })
  }

  setString(key: Buffer, value: Buffer, options?: SetOptions): void {
    const data = createStringData(value, options?.encoding)
    // An edited string is a new object, not the argument (APPEND).
    if (!this.originTransaction || data.encoding === 'raw') {
      this.set(key, data, options)
      return
    }

    const hadDeadline = this.getLiveEntry(key)?.expiresAt !== undefined
    this.set(key, data, options)
    const entry = this.entries.get(keyId(key))
    if (entry?.value.type !== 'string') return
    entry.value.heldBy = {
      transaction: this.originTransaction,
      expireRoom:
        hadDeadline || entry.expiresAt !== undefined || hasExpireRoom(key),
    }
  }

  delete(key: Buffer): boolean {
    // In import mode DEL takes an expired key that is stored like any other.
    const existing = this.isImporting()
      ? this.entries.get(keyId(key))
      : this.getLiveEntry(key)
    if (!existing) {
      return false
    }

    this.removeEntry(existing, 'delete')
    return true
  }

  /**
   * {@link delete}, of a key past its deadline but still stored too: its
   * removal is a deletion like any other, not an expiry.
   */
  deleteStored(key: Buffer): void {
    const entry = this.entries.get(keyId(key))
    if (entry) this.removeEntry(entry, 'delete')
  }

  /**
   * Drop a key whose slot went to another cluster node. It counts as modified
   * (WATCH, client-side caching), but only the replicas, which get a DEL,
   * announce it (`delKeysInSlot`, valkey@9.0.0 cluster_legacy.c:7081).
   */
  handOver(key: Buffer): void {
    if (this.entries.delete(keyId(key))) {
      this.emit({
        type: 'delete',
        database: this.id,
        key: Buffer.from(key),
        notification: { unannounced: true },
        replicaEvents: ['del'],
      })
    }
  }

  /**
   * {@link handOver} before 7.2: the key goes without counting as modified, and
   * the replicas keep it (a bare `dbDelete`, redis@7.0.15 cluster.c:7061). Only
   * a client blocked on it may notice.
   */
  dropUnsignalled(key: Buffer): void {
    if (this.entries.delete(keyId(key))) this.signalKeyReady(key)
  }

  /**
   * Store a key that comes from another cluster node as the commands named by
   * `events` would, one event each.
   */
  takeOver(
    { key, value, expiresAt }: KeyspaceEntry,
    [first, ...rest]: readonly string[],
    options: Pick<SetOptions, 'onReplica'>,
  ): void {
    this.withOrigin(first).set(key, value, options)
    for (const event of rest) {
      this.withOrigin(event).emit({
        type: 'notify',
        database: this.id,
        key,
        valueType: value.type,
      })
    }
    if (expiresAt !== undefined) this.expire(key, expiresAt)
  }

  /**
   * Delete a key a command has just given a deadline already past, as an
   * expiry rather than a delete: the `evict` event, published as `expired`
   * (class `x`). Valkey 8.1+ does this for SET / GETEX / the EXPIRE family
   * (`deleteExpiredKeyFromOverwriteAndPropagate`); Redis and earlier Valkey
   * use {@link delete}, published as `del` (#527).
   */
  expireNow(key: Buffer): boolean {
    const existing = this.getLiveEntry(key)
    if (!existing) {
      return false
    }

    this.removeEntry(existing, 'evict', true)
    return true
  }

  expire(key: Buffer, expiresAt: Int64): boolean {
    const entry = this.getLiveEntry(key)
    if (!entry) {
      return false
    }

    // Where the object embeds its deadline, one without room is made anew.
    if (this.embedsKeys) dropReference(entry, false)
    entry.expiresAt = expiresAt
    this.noteKeyExpiry(expiresAt)
    this.settleEmbedding(entry)
    this.emit({
      type: 'expire',
      database: this.id,
      key: entry.key,
      expiresAt,
    })
    return true
  }

  persist(key: Buffer): boolean {
    const entry = this.getLiveEntry(key)
    if (!entry || entry.expiresAt === undefined) {
      return false
    }

    delete entry.expiresAt
    this.emit({
      type: 'persist',
      database: this.id,
      key: entry.key,
    })
    return true
  }

  getExpiration(key: Buffer): ExpirationState {
    const entry = this.getLiveEntry(key)
    if (!entry) {
      return { kind: 'missing' }
    }

    // Import mode stores negative deadlines too, and real servers read -1 as
    // none (`objectGetExpire()`).
    if (entry.expiresAt === undefined || entry.expiresAt === -1) {
      return { kind: 'persistent' }
    }

    return { kind: 'expires', expiresAt: entry.expiresAt }
  }

  getHash(key: Buffer): RedisHashData | null {
    return this.getTyped<RedisHashData>(key, 'hash')
  }

  getList(key: Buffer): RedisListData | null {
    return this.getTyped<RedisListData>(key, 'list')
  }

  getSet(key: Buffer): RedisSetData | null {
    return this.getTyped<RedisSetData>(key, 'set')
  }

  getSortedSet(key: Buffer): RedisSortedSetData | null {
    return this.getTyped<RedisSortedSetData>(key, 'zset')
  }

  getStream(key: Buffer): RedisStreamData | null {
    return this.getTyped<RedisStreamData>(key, 'stream')
  }

  /**
   * Read-modify-write a single key under its expected type, shared by the typed
   * `updateHash`/`updateList`/... wrappers. Private on purpose: it hands the
   * mutator the *untracked* value, which skips the `Tracked*` layer and with it
   * hash-field TTL expiry. Go through a wrapper.
   *
   * The mutator gets the value plus a tracker, and must mark what it did:
   * `markChanged` for a WATCH-dirtying write, `markCommitted` to persist an
   * in-place change to an **already-existing** key that is announced (a
   * `notify` event) without dirtying, `markPropagated` to persist an in-place
   * change to an existing key that is neither announced nor dirtying but still
   * replicated (a `propagate` event). Creating the key dirties either way —
   * see `if (dirty || !existing)` below. An unmarked mutation emits no event.
   *
   * Sharp edge (pre-existing): only a **brand-new** key is rolled back on a
   * throw. For an existing key the mutator writes straight through the stored
   * object (`getLiveEntry` returns the entry, not a copy), so a mutator that
   * throws or forgets to mark leaves its partial edit in the keyspace with no
   * event emitted — e.g. a ghost empty hash that `getType` still reports as
   * `hash`, a state only Valkey can have ({@link addEmptyHash}).
   */
  private update<TValue extends RedisDataValue, TResult>(
    key: Buffer,
    expectedType: TValue['type'],
    createValue: () => TValue,
    mutator: (value: TValue, tracker: KeyspaceMutationTracker) => TResult,
  ): TResult {
    const existing = this.getLiveEntry(key)

    if (existing && existing.value.type !== expectedType) {
      throw new WrongTypeRedisError()
    }

    // For a new key, mutate a not-yet-committed entry: if the mutator throws,
    // the keyspace is left untouched (no ghost empty collection persists).
    const entry: StoredEntry = existing ?? {
      key: Buffer.from(key),
      value: createValue(),
      access: newKeyAccess(this.clock.now()),
    }
    const wasEmptyHash = isEmptyHash(existing)
    const from = elementCount(entry.value)

    let dirty = false
    let committed = false
    let propagated = false
    let replicaEvents: string[] | undefined
    const steps: ReplayStep[] = []
    const tracker: KeyspaceMutationTracker = {
      markChanged: () => {
        dirty = true
      },
      markCommitted: () => {
        committed = true
      },
      markPropagated: () => {
        propagated = true
      },
      announceOnReplica: (...events) => {
        replicaEvents = [...(replicaEvents ?? []), ...events]
      },
      record: step => {
        steps.push(step)
      },
    }

    const result = mutator(entry.value as TValue, tracker)
    const id = keyId(key)

    if (!dirty && !committed) {
      // A propagate-only change mutated the existing entry in place.
      if (propagated && existing) {
        this.emitPropagate(existing, replicaEvents)
      }
      return result
    }

    // Centralized "delete the key when its collection is empty" rule, so each
    // command no longer has to remember to clean up emptied hashes/lists/etc.
    // Like real Redis, the removal itself (hdel, lpop, ...) is announced first,
    // then `del`; the `delete` alone is the modified-key signal, except to
    // client-side caching, which hears of it where `signalOrder()` says.
    if (isEmptyCollection(entry.value)) {
      if (existing) {
        const order = this.signalOrder()
        this.entries.delete(id)
        this.emitNotify(entry, replicaEvents, EMPTYING_SIGNAL[order])
        this.emit({
          type: 'delete',
          database: this.id,
          key: entry.key,
          ...DELETE_SIGNAL[order],
          // Announced as DEL there, like the commands of `replicaEvents`.
          ...(replicaEvents && { replicaEvents: ['del'] }),
        })
      }
      return result
    }

    this.entries.set(id, entry)
    this.accessedKeys?.add(id)
    // A markChanged write always dirties WATCH. A markCommitted-only change
    // dirties only when it creates the key (`!existing`): real Redis treats
    // bringing a watched key into existence as a write, but leaves a WATCH
    // intact for in-place metadata changes to an already-existing key — while
    // still announcing them, hence `notify`.
    if (!existing && !this.originAnnouncedNew) {
      this.announceNew(entry.key)
    }
    if (dirty || !existing) {
      this.emitWrite(entry, {
        replicaEvents,
        wasEmptyHash,
        replay: { kind: 'update', from, steps },
      })
    } else {
      // Announced in place: the replica still needs the new value.
      this.emitNotify(entry, replicaEvents)
      this.emitPropagate(entry)
    }
    return result
  }

  /**
   * Add `key` as a hash without fields if it does not exist, as Valkey's
   * HSETEX with a time already past does. It is there for every command until
   * one deletes it, but it is not seen by WATCH, and neither replicated nor
   * loaded from an RDB file: the replicas do not have it.
   */
  addEmptyHash(key: Buffer): void {
    if (this.getLiveEntry(key)) return

    this.accessedKeys?.add(keyId(key))
    this.store({
      key: Buffer.from(key),
      value: createHashData(),
      access: newKeyAccess(this.clock.now()),
    })
    this.unpropagated().announceNew(key)
  }

  /**
   * Remove `key` if it is an empty hash ({@link addEmptyHash}), without an
   * event: WATCH does not see it, and the replicas have no such key.
   */
  dropEmptyHash(key: Buffer): void {
    if (isEmptyHash(this.getLiveEntry(key))) this.entries.delete(keyId(key))
  }

  updateHash<TResult>(
    key: Buffer,
    mutator: (hash: TrackedHashData) => TResult,
  ): TResult {
    const id = keyId(key)
    if (this.isReplica && this.isHashFieldDue(id)) {
      return this.readUnexpiredFields(key, mutator)
    }
    if (this.expiresKeys()) this.purgeExpiredHashFields(key)
    return this.updateTyped(
      key,
      'hash',
      createHashData,
      mutator,
      (value, tracker) =>
        new TrackedHashData(
          value,
          tracker,
          this.clock,
          expiresAt => this.noteHashFieldExpiry(id, expiresAt),
          () => this.isHashFieldDue(id),
          this.expiryPolicy(),
        ),
    )
  }

  /**
   * {@link updateHash} on a replica, which runs no writes: on a copy, since
   * the expired fields are only hidden until the master deletes them.
   */
  private readUnexpiredFields<TResult>(
    key: Buffer,
    reader: (hash: TrackedHashData) => TResult,
  ): TResult {
    const ignore = () => {}
    return reader(
      new TrackedHashData(
        this.getHash(key) ?? createHashData(),
        {
          markChanged: ignore,
          markCommitted: ignore,
          markPropagated: ignore,
          announceOnReplica: ignore,
          record: ignore,
        },
        this.clock,
      ),
    )
  }

  updateList<TResult>(
    key: Buffer,
    mutator: (list: TrackedListData) => TResult,
  ): TResult {
    return this.updateTyped(
      key,
      'list',
      createListData,
      mutator,
      (value, tracker) => new TrackedListData(value, tracker),
    )
  }

  updateSet<TResult>(
    key: Buffer,
    mutator: (set: TrackedSetData) => TResult,
  ): TResult {
    return this.updateTyped(
      key,
      'set',
      createSetData,
      mutator,
      (value, tracker) => new TrackedSetData(value, tracker),
    )
  }

  updateSortedSet<TResult>(
    key: Buffer,
    mutator: (zset: TrackedSortedSetData) => TResult,
  ): TResult {
    return this.updateTyped(
      key,
      'zset',
      createSortedSetData,
      mutator,
      (value, tracker) => new TrackedSortedSetData(value, tracker),
    )
  }

  updateStream<TResult>(
    key: Buffer,
    mutator: (stream: TrackedStreamData) => TResult,
  ): TResult {
    return this.updateTyped(
      key,
      'stream',
      createStreamData,
      mutator,
      (value, tracker) => new TrackedStreamData(value, tracker),
    )
  }

  /** Unlike the other types' updates, a missing key is made by `create`. */
  updateVectorSet<TResult>(
    key: Buffer,
    create: () => RedisVectorSetData,
    mutator: (set: TrackedVectorSetData) => TResult,
  ): TResult {
    return this.updateTyped(
      key,
      'vectorset',
      create,
      mutator,
      (value, tracker) => new TrackedVectorSetData(value, tracker),
    )
  }

  /**
   * Real Redis' `signalModifiedKey` on its own, for a command that signals a
   * key it left as it was, or that does not exist: it dirties a WATCH and
   * invalidates client-side caches, and is not propagated.
   */
  signalModified(key: Buffer): void {
    const entry = this.getLiveEntry(key)
    const db = this.unpropagated()
    if (entry) {
      db.emitWrite(entry)
      return
    }
    db.emit({ type: 'delete', database: this.id, key })
  }

  /**
   * Drop a hash's expired fields as a mutation of their own, published as
   * `hexpired` (then `del` if that empties the hash) — never under the name of
   * the command that happened to touch the key.
   *
   * Two callers, mirroring real Redis in its default mode (active expiry on):
   * - the active sweep ({@link sweepExpired}, every server tick), which is what
   *   publishes `hexpired` / `del` with no access to the key at all, and makes
   *   `EXISTS` report the emptied hash as gone;
   * - `updateHash`, as a lazy fallback for a field that expired since the last
   *   tick, so no command ever observes an expired field.
   *
   * The lazy fallback differs from real Redis with active expiry *disabled*
   * (`DEBUG SET-ACTIVE-EXPIRE 0`), where only field lookups (HGET, HEXISTS)
   * expire a field and whole-hash reads (HGETALL, HLEN, ...) leave it in
   * place, publish nothing and keep a WATCH intact; here any hash access
   * purges, publishes `hexpired` and dirties a WATCH on the key.
   */
  private purgeExpiredHashFields(key: Buffer, now = this.clock.now()): void {
    const id = keyId(key)
    if (!this.isHashFieldDue(id, now)) {
      return
    }

    const entry = this.getLiveEntry(key)
    if (!entry || entry.value.type !== 'hash') {
      this.hashFieldExpiry.delete(id)
      return
    }

    const expired: string[] = []
    let next: Int64 | undefined
    for (const [fieldId, field] of entry.value.fields) {
      if (field.expiresAt === undefined) continue
      if (field.expiresAt <= now) expired.push(fieldId)
      else if (next === undefined || field.expiresAt < next) {
        next = field.expiresAt
      }
    }
    if (next === undefined) {
      this.hashFieldExpiry.delete(id)
    } else {
      this.hashFieldExpiry.set(id, next)
    }
    if (expired.length === 0) {
      return
    }

    this.withOrigin('hexpired')
      .signalling('last')
      .update(key, 'hash', createHashData, (hash, tracker) => {
        for (const fieldId of expired) {
          hash.fields.delete(fieldId)
          tracker.record(value =>
            deleteHashField(value as RedisHashData, fieldId),
          )
        }
        tracker.markChanged()
        const deletions = this.expiresFieldsAtOnce ? 1 : expired.length
        tracker.announceOnReplica(...Array<string>(deletions).fill('hdel'))
      })
  }

  // Whether a field of the hash may be expired; false means none is.
  private isHashFieldDue(id: string, now = this.clock.now()): boolean {
    const due = this.hashFieldExpiry.get(id)
    return due !== undefined && due <= now
  }

  // Lower the earliest-key-deadline bound to `expiresAt` if earlier.
  private noteKeyExpiry(expiresAt: Int64): void {
    const { due } = this.keyExpiry
    if (due === undefined || expiresAt < due) {
      this.keyExpiry.due = expiresAt
    }
  }

  // Lower the key's earliest-field-deadline bound to `expiresAt` if earlier.
  private noteHashFieldExpiry(id: string, expiresAt: Int64): void {
    const due = this.hashFieldExpiry.get(id)
    if (due === undefined || expiresAt < due) {
      this.hashFieldExpiry.set(id, expiresAt)
    }
  }

  private getTyped<TValue extends RedisDataValue>(
    key: Buffer,
    expectedType: TValue['type'],
  ): TValue | null {
    const value = this.readTyped<TValue>(key, expectedType)
    return value && (cloneRedisDataValue(value) as TValue)
  }

  private readTyped<TValue extends RedisDataValue>(
    key: Buffer,
    expectedType: TValue['type'],
  ): StoredView<TValue> | null {
    const value = this.read(key)
    if (!value) return null
    if (value.type !== expectedType) throw new WrongTypeRedisError()
    return value as StoredView<TValue>
  }

  private updateTyped<TValue extends RedisDataValue, TTracked, TResult>(
    key: Buffer,
    expectedType: TValue['type'],
    createValue: () => TValue,
    mutator: (value: TTracked) => TResult,
    track: (value: TValue, tracker: KeyspaceMutationTracker) => TTracked,
  ): TResult {
    return this.update(key, expectedType, createValue, (value, tracker) =>
      mutator(track(value as TValue, tracker)),
    )
  }

  /**
   * The server is a master from now on: it expires its own keys. For the
   * database itself, never a {@link withOrigin} view.
   */
  becomeMaster(): void {
    this.isReplica = false
  }

  /** The server is a replica from now on: only its master expires keys. */
  becomeReplica(): void {
    this.isReplica = true
  }

  /** `endsFlushall`: see {@link RedisMutationEvent}. */
  flush(endsFlushall = false): void {
    const flushed = new Set(this.entries.keys())
    this.entries.clear()
    this.hashFieldExpiry.clear()
    delete this.keyExpiry.due
    this.emit(
      {
        type: 'flush',
        database: this.id,
        ...(endsFlushall && { endsFlushall }),
      },
      flushed,
    )
  }

  /**
   * SWAPDB: trade keys, deadlines and hash-field deadlines with `other`. What
   * listens stays with its database (real Redis' `dbSwapDatabases`): clients
   * watching or blocked on a key hear of its new value through
   * {@link subscribeKeySwap}. It is no mutation event, since real Redis
   * neither notifies nor invalidates for it. `client` is the one that asked.
   */
  swapWith(other: RedisDatabase, client?: OriginClient): void {
    swapMaps(this.entries, other.entries)
    swapMaps(this.hashFieldExpiry, other.hashFieldExpiry)
    const { due } = this.keyExpiry
    this.keyExpiry.due = other.keyExpiry.due
    other.keyExpiry.due = due

    this.signalSwap(other, client)
    other.signalSwap(this, client)
  }

  /** Tell the listeners of this database, which now holds `other`'s keys. */
  private signalSwap(other: RedisDatabase, client?: OriginClient): void {
    const now = this.clock.now()
    this.swapSignals.signalEach(id => {
      const entry = this.entries.get(id)
      const existed = other.entries.has(id)
      if (!entry && !existed) return null
      return {
        existed,
        valueType: entry?.value.type ?? null,
        expired: entry !== undefined && isPastDeadline(entry, now),
        client,
      }
    })
  }

  /** How many keys are stored, those that expired but are still there included. */
  size(): number {
    return this.entries.size
  }

  /**
   * The INFO keyspace counters: `keys`, how many of them carry a TTL
   * (`expires`), the mean remaining TTL of those in whole milliseconds
   * (`avgTtlMs`, 0 without any), and how many hashes hold a field with a TTL
   * (`subexpiry` / `keys_with_volatile_items`). Like {@link size}, they count
   * the keys and fields that expired but are still stored, and leave them.
   *
   * Real Redis's `avg_ttl` is a running estimate, sampled by its active-expire
   * cycle (0 until the first cycle that sees a volatile key); this is the
   * exact mean the estimate converges to.
   */
  keyspaceStats(now = this.clock.now()): {
    keys: number
    expires: number
    avgTtlMs: number
    hashesWithFieldTtl: number
  } {
    let expires = 0
    let ttlSumMs = 0
    let hashesWithFieldTtl = 0
    for (const entry of this.entries.values()) {
      if (entry.expiresAt === undefined) continue
      expires += 1
      // Negative for a key that expired but is still stored.
      ttlSumMs += Math.max(0, Number(addInt64(entry.expiresAt, -now)))
    }
    // Every hash with a field TTL is in `hashFieldExpiry` (the bound may be
    // stale, so each candidate is still checked); other hashes are skipped.
    for (const id of this.hashFieldExpiry.keys()) {
      const value = this.entries.get(id)?.value
      if (value?.type !== 'hash') continue
      for (const field of value.fields.values()) {
        if (field.expiresAt === undefined) continue
        hashesWithFieldTtl += 1
        break
      }
    }

    return {
      keys: this.entries.size,
      expires,
      // Integer division, as Redis computes `ttl_sum / ttl_samples`.
      avgTtlMs: expires === 0 ? 0 : Math.floor(ttlSumMs / expires),
      hashesWithFieldTtl,
    }
  }

  /**
   * Whether `key` holds a value that has not expired, looked up the way
   * cluster routing does (`LOOKUP_NOTOUCH | LOOKUP_NOSTATS |
   * LOOKUP_NONOTIFY | LOOKUP_NOEXPIRE`): an expired key counts as missing
   * but is left in place, and nothing is announced or counted.
   */
  peekExists(key: Buffer, now = this.clock.now()): boolean {
    const entry = this.entries.get(keyId(key))
    return entry !== undefined && !this.isHidden(entry, now)
  }

  /**
   * Whether `key` is past its deadline but not removed yet (real Redis'
   * `keyIsExpired`). Leaves the key in place; false for a missing key, and for
   * any key when the handle works for an import source.
   */
  isExpired(key: Buffer, now = this.clock.now()): boolean {
    const entry = this.entries.get(keyId(key))
    return entry !== undefined && this.isHidden(entry, now)
  }

  /**
   * The name of a random key that has not expired, null without any
   * (`dbRandomKey()`). An expired key it picks on the way is removed, as by any
   * access; the others stay. A replica and import mode remove none, so where
   * every key has a TTL they give up on the 100th pick, whose key may have
   * expired.
   */
  randomKey(random: RandomSource): Buffer | null {
    const entries = [...this.entries.values()]
    const allVolatile = entries.every(entry => entry.expiresAt !== undefined)
    for (let pick = 1; entries.length > 0; pick++) {
      const index = random.index(entries.length)
      const entry = entries[index]
      if (!this.evictIfExpired(entry)) return entry.key
      if (this.expiresKeys()) entries.splice(index, 1)
      else if (allVolatile && pick === 100) return entry.key
    }
    return null
  }

  /**
   * Every key, after an active-expiry sweep, in insertion order: the stored
   * Buffers, which are never changed in place.
   */
  keys(): Buffer[] {
    return this.readEntries().map(entry => entry.key)
  }

  /**
   * The keys that are not past their deadline, in insertion order. An expired
   * one stays in place, unannounced: KEYS only asks real Redis'
   * `keyIsExpired()`.
   */
  unexpiredKeys(): Buffer[] {
    const now = this.clock.now()
    return [...this.entries.values()]
      .filter(entry => !this.isHidden(entry, now))
      .map(entry => entry.key)
  }

  /**
   * Every stored entry itself, not a copy, after an active-expiry sweep, in
   * insertion order. For looking only, like {@link read}. Expired keys that a
   * replica or import mode still holds are left out ({@link isHidden}).
   */
  readEntries(): StoredView<KeyspaceEntry>[] {
    this.sweepExpired()
    const entries = Array.from(this.entries.values())
    const now = this.clock.now()
    return entries.filter(entry => !this.isHidden(entry, now))
  }

  /**
   * The entry the keyspace holds for `key`, an expired one not removed yet
   * included (a plain `dictFind()`). No access to the key. For looking only,
   * like {@link read}.
   */
  storedEntry(key: Buffer): StoredView<StoredEntry> | null {
    return this.entries.get(keyId(key)) ?? null
  }

  /** Every entry the keyspace holds; see {@link storedEntry}. */
  storedEntries(): StoredView<StoredEntry>[] {
    return [...this.entries.values()]
  }

  /**
   * Add or replace a key as loading an RDB file does (`dbAddRDBLoad()`):
   * nothing is signalled, and a master leaves out one past its deadline.
   */
  load(entry: StoredEntry): void {
    if (this.isReplica || !isPastDeadline(entry, this.clock.now()))
      this.store(entry)
  }

  /** Every entry as a private copy, after an active-expiry sweep. */
  entriesSnapshot(): KeyspaceEntry[] {
    return this.readEntries().map(copyEntry)
  }

  /**
   * {@link entriesSnapshot} for a full resync, which brings the replicas the
   * read counters of the stream groups as well, and the expired keys import
   * mode keeps, but no empty hash ({@link addEmptyHash}).
   */
  resyncSnapshot(): KeyspaceEntry[] {
    for (const { value } of this.entries.values()) {
      if (value.type !== 'stream') continue
      for (const group of value.groups.values()) {
        delete group.replicaEntriesRead
      }
    }
    this.sweepExpired()
    return [...this.entries.values()]
      .filter(({ value }) => !isEmptyCollection(value))
      .map(copyEntry)
  }

  /**
   * Active expiry: evict expired keys, then purge expired fields of the
   * hashes whose earliest field deadline is due. Returns the number of keys
   * removed: none on a replica, whose master does this, and none in import
   * mode, where the import source does.
   */
  sweepExpired(now = this.clock.now()): number {
    if (!this.expiresKeys()) return 0

    let count = 0

    for (const entry of this.dueEntries(now)) {
      if (this.evictIfExpired(entry, now)) {
        count += 1
      }
    }

    for (const [id, due] of Array.from(this.hashFieldExpiry)) {
      if (due > now) continue
      const entry = this.entries.get(id)
      if (!entry) {
        this.hashFieldExpiry.delete(id)
        continue
      }

      this.purgeExpiredHashFields(entry.key, now)
      if (!this.entries.has(id)) count += 1
    }

    return count
  }

  /**
   * The entries past their deadline, in insertion order. The bound is reset
   * only when there are none, so it never hides one still to be evicted.
   */
  private dueEntries(now: number): KeyspaceEntry[] {
    const { due } = this.keyExpiry
    if (due === undefined || due > now) {
      return []
    }

    const expired: KeyspaceEntry[] = []
    let next: Int64 | undefined
    for (const entry of this.entries.values()) {
      if (entry.expiresAt === undefined) continue
      if (isPastDeadline(entry, now)) expired.push(entry)
      else if (next === undefined || entry.expiresAt < next) {
        next = entry.expiresAt
      }
    }
    if (expired.length === 0) {
      this.keyExpiry.due = next
    }
    return expired
  }

  subscribe(listener: RedisMutationListener): Unsubscribe {
    return this.mutations.subscribe(listener)
  }

  subscribeKey(key: Buffer, listener: RedisMutationListener): Unsubscribe {
    return this.mutations.subscribeKey(key, listener)
  }

  /**
   * Wake the clients blocked on `key` without modifying it (real Redis'
   * `signalKeyAsReady`): no WATCH is dirtied and no notification fires.
   * `XGROUP DESTROY` sends it so a blocked `XREADGROUP` on that group re-runs
   * and replies NOGROUP.
   */
  signalKeyReady(key: Buffer): void {
    this.readySignals.signal(key, this.originClient)
  }

  subscribeKeyReady(
    key: Buffer,
    listener: (client: OriginClient | undefined) => void,
  ): Unsubscribe {
    return this.readySignals.subscribe(key, listener)
  }

  /**
   * Hear of every SWAPDB of this database that `key` takes part in: one of the
   * two databases held it.
   */
  subscribeKeySwap(
    key: Buffer,
    listener: (swap: KeySwap) => void,
  ): Unsubscribe {
    return this.swapSignals.subscribe(key, listener)
  }

  /** The entry of a key that has not expired; a lookup, so an access to it. */
  private getLiveEntry(
    key: Buffer,
    forWriting = this.originWrites,
  ): StoredEntry | null {
    const id = keyId(key)
    const entry = this.entries.get(id)
    if (!entry) {
      return null
    }

    if (this.evictIfExpired(entry, undefined, forWriting)) {
      return null
    }

    if (this.accessedKeys) {
      entry.access = accessed(
        entry.access,
        !this.accessedKeys.has(id),
        this.clock.now(),
        this.random,
      )
      this.accessedKeys.add(id)
    }
    return entry
  }

  /**
   * What becomes of the keys and hash fields past their deadline that this
   * handle meets (`getExpirationPolicyWithFlags()`, valkey@9.0.0
   * expire.c:966). In import mode their removal is left to the import source,
   * which sees them as they are; any other client finds them missing, and
   * removes a key it looks up for writing.
   */
  private expiryPolicy(forWriting = false): ExpiryPolicy {
    if (this.isReplica) return 'keep'
    if (!this.isImporting()) return 'delete'
    if (this.originClient?.attributes?.importSource) return 'ignore'
    return forWriting ? 'delete' : 'keep'
  }

  /** Whether the database removes expired keys by itself. */
  private expiresKeys(): boolean {
    return !this.isReplica && !this.isImporting()
  }

  /** Whether the entry is expired for this handle, stored or not. */
  private isHidden(entry: KeyspaceEntry, now: number): boolean {
    return isPastDeadline(entry, now) && this.expiryPolicy() !== 'ignore'
  }

  // Whether the entry is expired for this handle; removes it where that is up
  // to the handle ({@link expiryPolicy}).
  private evictIfExpired(
    entry: KeyspaceEntry,
    now = this.clock.now(),
    forWriting = false,
  ): boolean {
    if (!isPastDeadline(entry, now)) {
      return false
    }

    const policy = this.expiryPolicy(forWriting)
    if (policy === 'delete') this.removeEntry(entry, 'evict')
    return policy !== 'ignore'
  }

  /**
   * Remove a key: `delete` publishes `del`, `evict` publishes `expired`.
   * `pastDeadline` marks an `evict` a command made ({@link expireNow}).
   */
  private removeEntry(
    entry: KeyspaceEntry,
    type: 'delete' | 'evict',
    pastDeadline = false,
  ): void {
    this.entries.delete(keyId(entry.key))
    this.emit(
      type === 'evict' && pastDeadline
        ? { type, database: this.id, key: entry.key, pastDeadline }
        : { type, database: this.id, key: entry.key },
    )
  }

  private emitWrite(
    entry: KeyspaceEntry,
    {
      replicaEvents,
      wasEmptyHash,
      replay,
    }: {
      replicaEvents?: readonly string[]
      wasEmptyHash?: boolean
      replay?: ReplicaReplay
    } = {},
  ): void {
    const signal = WRITE_SIGNAL[this.signalOrder()]
    this.emit({
      type: 'write',
      database: this.id,
      key: entry.key,
      value: entry.value,
      valueType: entry.value.type,
      expiresAt: entry.expiresAt,
      ...(replicaEvents && { replicaEvents }),
      ...(wasEmptyHash && { wasEmptyHash }),
      ...(replay && { replay }),
      ...(signal && { signal }),
    })
  }

  private signalOrder(): SignalOrder {
    if (this.originSignal) return this.originSignal
    const event = this.originNotification?.notifyEvent ?? this.origin
    return (event !== undefined && this.signalOrders.get(event)) || 'first'
  }

  private emit(
    event: RedisMutationEvent,
    flushedKeys?: ReadonlySet<string>,
  ): void {
    this.mutations.emit(
      this.origin === undefined && !this.originUnpropagated
        ? event
        : {
            ...event,
            command: this.origin,
            notification: this.originNotification,
            client: this.originClient,
            ...(this.originViaScript ? { viaScript: true } : {}),
            // A key found expired on the way is deleted on the replicas too.
            ...(this.originUnpropagated && event.type !== 'evict'
              ? { unpropagated: true }
              : {}),
            ...(this.missedKeys?.length && this.isOwnChange(event)
              ? { missedKeys: this.missedKeys.splice(0) }
              : {}),
          },
      flushedKeys,
    )
  }

  /**
   * Whether `event` is propagated as this handle's command itself: not a
   * lookup, nor what the command found expired, whose deletion the replicas
   * get ahead of the command.
   */
  private isOwnChange(event: RedisMutationEvent): boolean {
    return (
      event.type !== 'keymiss' &&
      event.type !== 'evict' &&
      this.origin !== 'hexpired' &&
      !this.originUnpropagated
    )
  }

  private emitPropagate(
    entry: KeyspaceEntry,
    replicaEvents?: readonly string[],
  ): void {
    this.emit({
      type: 'propagate',
      database: this.id,
      key: entry.key,
      value: entry.value,
      valueType: entry.value.type,
      expiresAt: entry.expiresAt,
      ...(replicaEvents && { replicaEvents }),
    })
  }

  private emitNotify(
    entry: KeyspaceEntry,
    replicaEvents?: readonly string[],
    signal?: InvalidationPoint,
  ): void {
    this.emit({
      type: 'notify',
      database: this.id,
      key: entry.key,
      valueType: entry.value.type,
      ...(replicaEvents && { replicaEvents }),
      ...(signal && { signal }),
    })
  }
}

/** The signal of a write; the default ({@link invalidationPoint}) if absent. */
const WRITE_SIGNAL: Readonly<
  Record<SignalOrder, InvalidationPoint | undefined>
> = { first: undefined, event: 'after', last: 'after', none: 'none' }

/** The signal of the event ahead of the `del` of an emptied collection. */
const EMPTYING_SIGNAL: Readonly<Record<SignalOrder, InvalidationPoint>> = {
  first: 'before',
  event: 'after',
  last: 'none',
  none: 'none',
}

/** The signal of that `del`: by default the event ahead of it has it. */
const DELETE_SIGNAL: Readonly<
  Record<SignalOrder, Pick<RedisMutationEvent, 'signal'>>
> = {
  first: {},
  event: {},
  last: { signal: 'after' },
  none: { signal: 'none' },
}

function signalOf({
  signal,
}: RedisMutationEvent): Pick<RedisMutationEvent, 'signal'> {
  return signal ? { signal } : {}
}

function keyId(key: Buffer): string {
  return key.toString('hex')
}

// Turns a master's value into its replica's: without the consumers real Redis
// does not propagate until an entry goes to them, and with the read counters
// it did propagate.
function dropUnpropagated(value: RedisDataValue): void {
  if (value.type !== 'stream') return
  for (const group of value.groups.values()) {
    for (const [id, consumer] of group.consumers) {
      if (consumer.unpropagated) group.consumers.delete(id)
    }
    if (group.replicaEntriesRead !== undefined) {
      group.entriesRead = group.replicaEntriesRead
      delete group.replicaEntriesRead
    }
  }
}

function swapMaps<TValue>(
  first: Map<string, TValue>,
  second: Map<string, TValue>,
): void {
  const held = [...first]
  first.clear()
  for (const [id, value] of second) first.set(id, value)
  second.clear()
  for (const [id, value] of held) second.set(id, value)
}

function copyEntry({
  key,
  value,
  expiresAt,
}: StoredView<KeyspaceEntry>): KeyspaceEntry {
  return {
    key: Buffer.from(key),
    value: cloneRedisDataValue(value),
    expiresAt,
  }
}

function isPastDeadline(entry: KeyspaceEntry, now: number): boolean {
  const { expiresAt } = entry
  // A negative deadline never ends (`timestampIsExpired()`).
  return expiresAt !== undefined && expiresAt >= 0 && expiresAt <= now
}

// See `RedisDatabase.addEmptyHash`.
function isEmptyHash(entry: KeyspaceEntry | null | undefined): boolean {
  return entry?.value.type === 'hash' && isEmptyCollection(entry.value)
}

/**
 * The value a replica holding `current` makes of a write itself. Undefined
 * where no limit decides the encoding, or where the replica does not have what
 * the write goes by: it then takes the master's value.
 */
function replayedValue(
  { replay, valueType }: Extract<RedisMutationEvent, { type: 'write' }>,
  current: RedisDataValue | undefined,
  replica: ReplicaContext,
): RedisDataValue | undefined {
  if (!replay || !hasLimitedEncoding(valueType)) return undefined
  if (replay.kind === 'store') {
    const value = replay.value(replica)
    if (value?.type !== valueType || isEmptyCollection(value)) return undefined
    return cloneRedisDataValue(value)
  }

  const value = replay.from === 0 ? createCollection(valueType) : current
  if (value?.type !== valueType) return undefined
  // The steps of a list go by index.
  if (value.type === 'list' && value.values.length !== replay.from) {
    return undefined
  }
  const rules = replica.encodingRules()
  for (const step of replay.steps) step(value, rules)
  if (isEmptyCollection(value)) return undefined
  return value
}

function createCollection(
  type: RedisDataValue['type'],
): RedisDataValue | undefined {
  switch (type) {
    case 'hash':
      return createHashData()
    case 'list':
      return createListData()
    case 'set':
      return createSetData()
    case 'zset':
      return createSortedSetData()
    default:
      return undefined
  }
}

// A collection-typed value is "empty" when it holds no elements; a change that
// leaves it so deletes the key (matching real Redis). Strings are always a real
// value (even ""), and empty streams persist (e.g. XGROUP CREATE MKSTREAM), so
// neither is ever auto-deleted here.
export function isEmptyCollection(value: StoredView<RedisDataValue>): boolean {
  switch (value.type) {
    case 'hash':
      return value.fields.size === 0
    case 'list':
      return value.values.length === 0
    case 'set':
    case 'zset':
      return value.members.size === 0
    case 'vectorset':
      return value.elements.size === 0
    // 'string' is unreachable today and therefore untested: `update` is private
    // and its only caller, `updateTyped`, is reached through the typed
    // wrappers, none of which passes 'string' (there is no `updateString` —
    // strings are written whole via `set`/`setString`, which has no
    // empty-collection rule). Kept for exhaustiveness: the switch has no
    // `default`, so deleting the arm breaks the build. If a future
    // `updateString` wrapper appears, or `update` is widened, this arm becomes
    // live and must stay `false` — otherwise `SET k ""` starts deleting the key.
    case 'string':
    case 'stream':
      return false
  }
}

/** Ends a string's {@link RedisStringData.heldBy}: its object is a new one. */
function dropReference({ value }: StoredEntry, always: boolean): void {
  if (value.type === 'string' && (always || !value.heldBy?.expireRoom)) {
    delete value.heldBy
  }
}

import type { ServerClock } from '../core/clock'
import { addInt64, type Int64 } from '../core/int64'
import type {
  RedisHashData,
  RedisHashField,
  RedisListData,
  RedisSetData,
  RedisSortedSetData,
  RedisSortedSetMember,
  RedisStreamConsumer,
  RedisStreamConsumerGroup,
  RedisStreamData,
  RedisStreamEntry,
  RedisVectorSetData,
  StreamId,
} from './data-types'
import type { ExpiryPolicy, KeyspaceMutationTracker } from './keyspace'
import {
  DEFAULT_HASH_ENCODING_RULES,
  deleteHashField,
  placeHashField,
  prepareHashForAdd,
  prepareHashForFieldTtl,
  settleHashMinExpire,
  writeHashField,
  type HashEncodingRules,
} from './hash-encoding'
import {
  DEFAULT_LIST_ENCODING_RULES,
  prepareListForAdd,
  recordListInsert,
  recordListPush,
  recordListRemoval,
  recordListReplace,
  shrinkList,
  type ListEncodingRules,
} from './list-encoding'
import {
  addSetMember,
  convertToIntsetIfPossible,
  DEFAULT_SET_ENCODING_RULES,
  prepareSetForAdd,
  rebuildAsListpack,
  type SetEncodingRules,
} from './set-encoding'
import {
  DEFAULT_ZSET_ENCODING_RULES,
  prepareZsetForAdd,
  writeZsetScore,
  zsetEncoding,
  type ZsetEncoding,
  type ZsetEncodingRules,
} from './zset-encoding'
import {
  ensureConsumer,
  findEntry,
  firstEntryAfter,
  firstEntryFrom,
  pendingEntriesSorted,
  streamEntriesReadAfterDelivery,
  type StreamLagRules,
} from './stream-groups'
import {
  cloneStreamId,
  compareStreamId,
  MIN_ID,
  streamIdKey,
} from './stream-ids'
import { appendToNodes, deleteFromNodes, streamNodes } from './stream-nodes'
import type { EncodedVector } from './vector-set'
import { deleteZsetMember } from './zset-order'

// Dirty tracking is operation-based, not a final-value diff. An effective
// mutating helper marks the key dirty when the operation changes structure, and
// commands pass forceDirty for Redis writes that must dirty WATCH even when the
// final value is equal (for example identical STORE rewrites or full-range
// LTRIM). Stream consumer-group / pending / last-id mutations deliberately do
// NOT mark the key dirty: real Redis leaves a WATCH on the stream key intact for
// those, only entry-set changes (XADD/XDEL/…) touch it. The ones real Redis
// still announces (XGROUP subcommands, XSETID) call markCommitted() instead;
// the rest (XACK, XREADGROUP, XCLAIM, XAUTOCLAIM) call markPropagated(), since
// real Redis still propagates them to its replicas.

/** What a command that sets, clears or expires field TTLs has done so far. */
type TtlUpdate = {
  /** The earliest deadline it replaced, removed or set. */
  touched?: Int64
  /** Whether it gave a field a deadline. */
  changed?: boolean
}

export class TrackedHashData {
  /** Set while {@link updateFieldTtls} runs. */
  private ttlUpdate?: TtlUpdate

  /**
   * @param onFieldExpiry told every field deadline this write sets, so the
   *   database can schedule active field expiry without rescanning the hash.
   * @param mayHaveExpired false when no field can be past its deadline, so
   *   `size` and `entries()` need not walk the hash to drop expired ones.
   * @param expired what becomes of a field past its deadline.
   */
  constructor(
    private readonly hash: RedisHashData,
    private readonly tracker: KeyspaceMutationTracker,
    private readonly clock: ServerClock,
    private readonly onFieldExpiry: (expiresAt: Int64) => void = () => {},
    private readonly mayHaveExpired: () => boolean = () => true,
    private readonly expired: ExpiryPolicy = 'delete',
  ) {}

  /** See {@link KeyspaceMutationTracker.announceOnReplica}. */
  announceOnReplica(...events: string[]): void {
    this.tracker.announceOnReplica(...events)
  }

  /** Changes the hash here and, under their own rules, on the replicas. */
  private change(
    rules: HashEncodingRules,
    step: (hash: RedisHashData, rules: HashEncodingRules) => void,
  ): void {
    this.tracker.record((value, own) => step(value as RedisHashData, own.hash))
    step(this.hash, rules)
  }

  /** The replicas get every deletion of a field as an HDEL. */
  private recordDeletion(id: string): void {
    this.tracker.record(value => deleteHashField(value as RedisHashData, id))
  }

  get size(): number {
    this.deleteExpiredFields()
    return this.hash.fields.size
  }

  getField(field: Buffer): RedisHashField | undefined {
    const id = field.toString('hex')
    const entry = this.hash.fields.get(id)
    if (!entry || this.expired === 'ignore') {
      return entry
    }

    if (isHashFieldExpired(entry, this.clock.now())) {
      if (this.expired === 'keep') return undefined
      this.hash.fields.delete(id)
      this.recordDeletion(id)
      this.tracker.markChanged()
      return undefined
    }

    return entry
  }

  hasField(field: Buffer): boolean {
    return this.getField(field) !== undefined
  }

  /**
   * Run on the pairs a command was given before writing them: settles whether
   * they convert the hash to a hashtable up front (#657).
   */
  prepareForAdd(
    pairs: readonly { field: Buffer; value: Buffer }[],
    rules: HashEncodingRules = DEFAULT_HASH_ENCODING_RULES,
  ): void {
    this.change(rules, (hash, own) => prepareHashForAdd(hash, pairs, own))
  }

  /**
   * {@link prepareForAdd} on the replicas alone: they get HINCRBYFLOAT as the
   * HSET of its result, which checks lengths that 6.2's HINCRBYFLOAT does not.
   */
  prepareReplicasForAdd(
    pairs: readonly { field: Buffer; value: Buffer }[],
  ): void {
    this.tracker.record((value, own) =>
      prepareHashForAdd(value as RedisHashData, pairs, own.hash),
    )
  }

  setField(
    field: Buffer,
    value: Buffer,
    options: {
      forceDirty?: boolean
      keepTtl?: boolean
      /** The deadline to give it, for a command that has read the field. */
      expiresAt?: Int64
    } = {},
    rules: HashEncodingRules = DEFAULT_HASH_ENCODING_RULES,
  ): { added: boolean; valueChanged: boolean } {
    // An expired field that is seen all the same is still set anew
    // (`hashTypeSet()`, valkey@9.0.0 t_hash.c:398).
    const seen = this.getField(field)
    const isExpired = seen && isHashFieldExpired(seen, this.clock.now())
    const existing = isExpired ? undefined : seen
    const valueChanged = !existing || !existing.value.equals(value)
    const expiresAt = options.keepTtl ? existing?.expiresAt : options.expiresAt
    const ttlChanged = existing?.expiresAt !== expiresAt

    this.change(rules, (hash, own) => {
      const entry = { field, value, expiresAt }
      writeHashField(hash, entry, own)
      if (ttlChanged) placeHashField(hash, entry)
    })
    if (expiresAt !== undefined) this.onFieldExpiry(expiresAt)
    if (options.forceDirty || valueChanged || ttlChanged) {
      this.tracker.markChanged()
    }
    return { added: existing === undefined, valueChanged }
  }

  setFieldIfAbsent(
    field: Buffer,
    value: Buffer,
    rules: HashEncodingRules = DEFAULT_HASH_ENCODING_RULES,
  ): boolean {
    if (this.hasField(field)) {
      return false
    }

    this.setField(field, value, {}, rules)
    return true
  }

  deleteField(field: Buffer): boolean {
    const existing = this.getField(field)
    if (!existing) {
      return false
    }

    const id = field.toString('hex')
    this.recordDeletion(id)
    if (this.ttlUpdate) {
      this.hash.fields.delete(id)
      if (existing.expiresAt !== undefined) {
        this.touchDeadline(existing.expiresAt)
      }
    } else {
      deleteHashField(this.hash, id)
    }
    this.tracker.markChanged()
    return true
  }

  /**
   * Runs `update`, the part of a command that sets, clears or expires field
   * TTLs, between what `hashTypeSetExInit()` and `hashTypeSetExDone()` do to a
   * Redis 7.4+ hash. The first makes a listpack a listpackex even when `update`
   * then changes nothing, which is neither announced nor seen by WATCH (#734),
   * nor known to the replicas. A time already past reaches those as HDEL.
   */
  updateFieldTtls<TResult>(
    rules: HashEncodingRules,
    update: () => TResult,
  ): TResult {
    prepareHashForFieldTtl(this.hash, rules)
    const ttlUpdate: TtlUpdate = {}
    this.ttlUpdate = ttlUpdate
    try {
      return update()
    } finally {
      this.ttlUpdate = undefined
      const { touched, changed } = ttlUpdate
      const now = this.clock.now()
      settleHashMinExpire(this.hash, touched, now)
      if (changed) {
        this.tracker.record(value =>
          settleHashMinExpire(value as RedisHashData, touched, now),
        )
      }
    }
  }

  private touchDeadline(expiresAt: Int64): void {
    const { ttlUpdate } = this
    if (!ttlUpdate) return
    if (ttlUpdate.touched === undefined || expiresAt < ttlUpdate.touched) {
      ttlUpdate.touched = expiresAt
    }
  }

  /** A deadline equal to the one the field has is a write as well. */
  setFieldExpiration(
    field: Buffer,
    expiresAt: Int64,
    rules: HashEncodingRules = DEFAULT_HASH_ENCODING_RULES,
  ): boolean {
    if (!this.ttlUpdate) {
      return this.updateFieldTtls(rules, () =>
        this.setFieldExpiration(field, expiresAt, rules),
      )
    }

    const entry = this.getField(field)
    if (!entry) {
      return false
    }

    if (entry.expiresAt !== undefined) this.touchDeadline(entry.expiresAt)
    this.touchDeadline(expiresAt)
    this.ttlUpdate.changed = true
    this.change(rules, (hash, own) => {
      prepareHashForFieldTtl(hash, own)
      if (own.fieldTtlHashtable) hash.encoding = 'hashtable'
      placeWithDeadline(hash, field, expiresAt)
    })
    this.onFieldExpiry(expiresAt)
    this.tracker.markChanged()
    return true
  }

  clearFieldExpiration(field: Buffer): boolean {
    const entry = this.getField(field)
    if (!entry || entry.expiresAt === undefined) {
      return false
    }

    this.change(DEFAULT_HASH_ENCODING_RULES, hash =>
      placeWithDeadline(hash, field, undefined),
    )
    this.tracker.markChanged()
    return true
  }

  entries(): Iterable<RedisHashField> {
    this.deleteExpiredFields()
    if (this.expired !== 'keep') return this.hash.fields.values()

    const now = this.clock.now()
    return [...this.hash.fields.values()].filter(
      field => !isHashFieldExpired(field, now),
    )
  }

  /**
   * The fields a random draw picks from, and how many: never an expired one,
   * also where it is seen (`hashTypeRandomElement()`, valkey@9.0.0
   * t_hash.c:841).
   */
  drawable(): { fields: Iterable<RedisHashField>; size: number } {
    if (this.expired === 'delete') {
      return { fields: this.entries(), size: this.hash.fields.size }
    }
    const now = this.clock.now()
    const fields = [...this.hash.fields.values()].filter(
      field => !isHashFieldExpired(field, now),
    )
    return { fields, size: fields.length }
  }

  private deleteExpiredFields(): void {
    if (this.expired !== 'delete' || !this.mayHaveExpired()) return

    const now = this.clock.now()
    let deleted = false

    for (const [id, entry] of this.hash.fields) {
      if (isHashFieldExpired(entry, now)) {
        this.hash.fields.delete(id)
        this.recordDeletion(id)
        deleted = true
      }
    }

    if (deleted) {
      this.tracker.markChanged()
    }
  }
}

/** Gives a field of the hash a deadline, or takes it away. */
function placeWithDeadline(
  hash: RedisHashData,
  field: Buffer,
  expiresAt: Int64 | undefined,
): void {
  const entry = hash.fields.get(field.toString('hex'))
  if (!entry) return

  if (expiresAt === undefined) delete entry.expiresAt
  else entry.expiresAt = expiresAt
  placeHashField(hash, entry)
}

function isHashFieldExpired(field: RedisHashField, now: number): boolean {
  return field.expiresAt !== undefined && field.expiresAt <= now
}

export class TrackedListData {
  constructor(
    private readonly list: RedisListData,
    private readonly tracker: KeyspaceMutationTracker,
  ) {}

  /** Changes the list here and, under their own rules, on the replicas. */
  private change<TResult>(
    rules: ListEncodingRules,
    step: (list: RedisListData, rules: ListEncodingRules) => TResult,
  ): TResult {
    this.tracker.record((value, own) => {
      step(value as RedisListData, own.list)
    })
    return step(this.list, rules)
  }

  get length(): number {
    return this.list.values.length
  }

  pushLeft(
    values: readonly Buffer[],
    rules: ListEncodingRules = DEFAULT_LIST_ENCODING_RULES,
  ): number {
    this.change(rules, (list, own) => {
      prepareListForAdd(list, values, own)
      for (const value of values) {
        recordListPush(list, value, 'left', own)
        list.values.unshift(value)
      }
    })
    this.tracker.markChanged()
    return this.list.values.length
  }

  pushRight(
    values: readonly Buffer[],
    rules: ListEncodingRules = DEFAULT_LIST_ENCODING_RULES,
  ): number {
    this.change(rules, (list, own) => {
      prepareListForAdd(list, values, own)
      for (const value of values) {
        recordListPush(list, value, 'right', own)
        list.values.push(value)
      }
    })
    this.tracker.markChanged()
    return this.list.values.length
  }

  pop(
    side: 'left' | 'right',
    rules: ListEncodingRules = DEFAULT_LIST_ENCODING_RULES,
  ): Buffer | null {
    return this.popMany(side, 1, rules)[0] ?? null
  }

  popMany(
    side: 'left' | 'right',
    count: number,
    rules: ListEncodingRules = DEFAULT_LIST_ENCODING_RULES,
  ): Buffer[] {
    const { length } = this.list.values
    const start = side === 'left' ? 0 : Math.max(0, length - count)
    const values = this.removeRange(start, Math.min(count, length), rules)
    if (side === 'right') {
      values.reverse()
    }
    if (values.length > 0) {
      this.shrink(rules)
      this.tracker.markChanged()
    }
    return values
  }

  /**
   * LMOVE onto the list itself: the element is popped, then pushed, and only
   * then may a quicklist turn back into a listpack.
   */
  rotate(
    from: 'left' | 'right',
    to: 'left' | 'right',
    rules: ListEncodingRules = DEFAULT_LIST_ENCODING_RULES,
  ): void {
    const at = from === 'left' ? 0 : this.list.values.length - 1
    const moved = this.removeRange(at, 1, rules)
    if (to === 'left') this.pushLeft(moved, rules)
    else this.pushRight(moved, rules)
    this.shrink(rules)
  }

  /** Announces a change made already, as another command's event. */
  markChanged(): void {
    this.tracker.markChanged()
  }

  private shrink(rules: ListEncodingRules): void {
    this.change(rules, shrinkList)
  }

  private removeRange(
    start: number,
    count: number,
    rules: ListEncodingRules,
  ): Buffer[] {
    return this.change(rules, (list, own) => {
      recordListRemoval(list, start, count, own)
      return list.values.splice(start, count)
    })
  }

  /** Replaces an element; false if there is none at `index`. */
  setAt(
    index: number,
    value: Buffer,
    rules: ListEncodingRules = DEFAULT_LIST_ENCODING_RULES,
  ): boolean {
    this.change(rules, (list, own) => prepareListForAdd(list, [value], own))
    if (index < 0 || index >= this.list.values.length) return false

    this.change(rules, (list, own) => {
      recordListReplace(list, index, value, own)
      list.values[index] = value
      shrinkList(list, own)
    })
    this.tracker.markChanged()
    return true
  }

  insertRelativeTo(
    pivot: Buffer,
    element: Buffer,
    position: 'before' | 'after',
    rules: ListEncodingRules = DEFAULT_LIST_ENCODING_RULES,
  ): number {
    this.change(rules, (list, own) => prepareListForAdd(list, [element], own))
    const pivotIndex = this.list.values.findIndex(value => value.equals(pivot))
    if (pivotIndex === -1) {
      return -1
    }

    const after = position === 'after'
    this.change(rules, (list, own) => {
      recordListInsert(list, pivotIndex, element, after, own)
      list.values.splice(after ? pivotIndex + 1 : pivotIndex, 0, element)
    })
    this.tracker.markChanged()
    return this.list.values.length
  }

  removeMatching(
    count: number,
    element: Buffer,
    rules: ListEncodingRules = DEFAULT_LIST_ENCODING_RULES,
  ): number {
    const target = element.toString('binary')
    let removed = 0

    if (count === 0) {
      for (let i = this.list.values.length - 1; i >= 0; i--) {
        if (this.list.values[i].toString('binary') === target) {
          this.removeRange(i, 1, rules)
          removed++
        }
      }
    } else if (count > 0) {
      for (let i = 0; i < this.list.values.length && removed < count; i++) {
        if (this.list.values[i].toString('binary') === target) {
          this.removeRange(i, 1, rules)
          removed++
          i--
        }
      }
    } else {
      const absCount = Math.abs(count)
      for (
        let i = this.list.values.length - 1;
        i >= 0 && removed < absCount;
        i--
      ) {
        if (this.list.values[i].toString('binary') === target) {
          this.removeRange(i, 1, rules)
          removed++
        }
      }
    }

    if (removed > 0) {
      this.shrink(rules)
      this.tracker.markChanged()
    }
    return removed
  }

  trim(
    start: number,
    stop: number,
    options: { forceDirty?: boolean } = {},
    rules: ListEncodingRules = DEFAULT_LIST_ENCODING_RULES,
  ) {
    const originalLength = this.list.values.length
    const changed = start > stop || start > 0 || stop < originalLength - 1

    if (start > stop) {
      this.removeRange(0, originalLength, rules)
    } else {
      const kept = Math.min(stop + 1, originalLength)
      this.removeRange(kept, originalLength - kept, rules)
      this.removeRange(0, start, rules)
      this.shrink(rules)
    }
    if (options.forceDirty || changed) {
      this.tracker.markChanged()
    }
    return { empty: this.list.values.length === 0 }
  }
}

export class TrackedSetData {
  constructor(
    private readonly set: RedisSetData,
    private readonly tracker: KeyspaceMutationTracker,
  ) {}

  /** See {@link KeyspaceMutationTracker.announceOnReplica}. */
  announceOnReplica(...events: string[]): void {
    this.tracker.announceOnReplica(...events)
  }

  /** Changes the set here and, under their own rules, on the replicas. */
  private change<TResult>(
    rules: SetEncodingRules,
    step: (set: RedisSetData, rules: SetEncodingRules) => TResult,
  ): TResult {
    this.tracker.record((value, own) => {
      step(value as RedisSetData, own.set)
    })
    return step(this.set, rules)
  }

  get size(): number {
    return this.set.members.size
  }

  get intset(): boolean {
    return this.set.intset === true
  }

  hasMember(member: Buffer): boolean {
    return this.set.members.has(member.toString('hex'))
  }

  /**
   * Run before adding `sizeHint` members starting with `first`: settles the
   * encoding of a new set, and converts an intset about to overflow (#504).
   */
  prepareForAdd(
    first: Buffer,
    sizeHint: number,
    rules: SetEncodingRules = DEFAULT_SET_ENCODING_RULES,
  ): void {
    this.change(rules, (set, own) =>
      prepareSetForAdd(set, first, sizeHint, own),
    )
  }

  addMember(
    member: Buffer,
    rules: SetEncodingRules = DEFAULT_SET_ENCODING_RULES,
  ): boolean {
    if (this.set.members.has(member.toString('hex'))) {
      return false
    }
    this.change(rules, (set, own) => addSetMember(set, member, own))
    this.tracker.markChanged()
    return true
  }

  deleteMember(member: Buffer): boolean {
    return this.deleteMemberId(member.toString('hex'))
  }

  deleteMemberId(hex: string): boolean {
    const deleted = this.set.members.delete(hex)
    if (deleted) {
      this.tracker.record(value => {
        ;(value as RedisSetData).members.delete(hex)
      })
      this.tracker.markChanged()
    }
    return deleted
  }

  /** Members in storage order, as `[hex, member]` pairs. */
  memberEntries(): [string, Buffer][] {
    return Array.from(this.set.members.entries())
  }

  /**
   * `maybeConvertToIntset()`; see `convertToIntsetIfPossible`. Only SPOP does
   * it in place: the replicas get SREMs, which convert nothing.
   */
  convertToIntsetIfPossible(
    rules: SetEncodingRules = DEFAULT_SET_ENCODING_RULES,
  ): void {
    convertToIntsetIfPossible(this.set, rules)
  }

  /** SPOP's rebuild from 7.2, also the master's alone; `rebuildAsListpack`. */
  rebuildAsListpack(
    rules: SetEncodingRules = DEFAULT_SET_ENCODING_RULES,
  ): void {
    rebuildAsListpack(this.set, rules)
  }
}

export class TrackedSortedSetData {
  constructor(
    private readonly zset: RedisSortedSetData,
    private readonly tracker: KeyspaceMutationTracker,
  ) {}

  /** Changes the set here and, under their own rules, on the replicas. */
  private change<TResult>(
    rules: ZsetEncodingRules,
    step: (zset: RedisSortedSetData, rules: ZsetEncodingRules) => TResult,
  ): TResult {
    this.tracker.record((value, own) => {
      step(value as RedisSortedSetData, own.zset)
    })
    return step(this.zset, rules)
  }

  get size(): number {
    return this.zset.members.size
  }

  getMember(member: Buffer): RedisSortedSetMember | undefined {
    return this.zset.members.get(member.toString('hex'))
  }

  /** The encoding a real server would hold this set in (#512). */
  get encoding(): ZsetEncoding {
    return zsetEncoding(this.zset)
  }

  /**
   * ZADD's set-up before adding one pair per entry of `members`: settles a
   * new set's encoding and converts a listpack the pairs will not fit.
   */
  prepareForAdd(
    members: readonly Buffer[],
    rules: ZsetEncodingRules = DEFAULT_ZSET_ENCODING_RULES,
  ): void {
    this.change(rules, (zset, own) => prepareZsetForAdd(zset, members, own))
  }

  /**
   * `zsetAdd()`: write `score` for `member`, converting a listpack that
   * cannot take a new member, and storing what that encoding keeps (-0 is
   * 0 in a listpack from 7.0).
   */
  addScore(
    member: Buffer,
    score: number,
    rules: ZsetEncodingRules = DEFAULT_ZSET_ENCODING_RULES,
  ): { added: boolean; scoreChanged: boolean } {
    const existing = this.zset.members.get(member.toString('hex'))
    const stored = this.change(rules, (zset, own) =>
      writeZsetScore(zset, member, score, own),
    )
    const scoreChanged = !existing || existing.score !== stored
    if (scoreChanged) {
      this.tracker.markChanged()
    }
    return { added: existing === undefined, scoreChanged }
  }

  /**
   * SORT's in-place `zsetConvert(…, OBJ_ENCODING_SKIPLIST)`: no keyspace
   * change, only the encoding. The replicas do not hear of it.
   */
  convertToSkiplist(): void {
    this.zset.encoding = 'skiplist'
  }

  deleteMember(member: Buffer): boolean {
    return this.deleteMemberId(member.toString('hex'))
  }

  deleteMemberId(hex: string): boolean {
    const deleted = deleteZsetMember(this.zset.members, hex)
    if (deleted) {
      this.tracker.record(value => {
        deleteZsetMember((value as RedisSortedSetData).members, hex)
      })
      this.tracker.markChanged()
    }
    return deleted
  }

  entries(): IterableIterator<[string, RedisSortedSetMember]> {
    return this.zset.members.entries()
  }
}

// XREADGROUP delivery: a present entry carries its fields; a history read of an
// entry that has since been deleted carries fields === null.
export type StreamDelivery = { id: StreamId; fields: Buffer[] | null }
export type ClaimedEntry = { id: StreamId; fields: Buffer[] | null }
export type AutoClaimedEntry = { id: StreamId; fields: Buffer[] | null }
export type AutoClaimResult = {
  nextStartId: StreamId
  claimed: AutoClaimedEntry[]
  deleted: StreamId[]
}

export class TrackedStreamData {
  constructor(
    private readonly stream: RedisStreamData,
    private readonly tracker: KeyspaceMutationTracker,
  ) {}

  /** See {@link KeyspaceMutationTracker.announceOnReplica}. */
  announceOnReplica(...events: string[]): void {
    this.tracker.announceOnReplica(...events)
  }

  get value(): RedisStreamData {
    return this.stream
  }

  get lastId(): StreamId {
    return this.stream.lastId
  }

  appendEntry(id: StreamId, fields: Buffer[]): void {
    const nodes = streamNodes(this.stream)
    const entry = { id, fields }
    this.stream.entries.push(entry)
    appendToNodes(nodes, entry)
    this.stream.lastId = id
    this.stream.entriesAdded += 1n
    this.tracker.markChanged()
  }

  trim(callback: (stream: RedisStreamData) => number): number {
    const removed = callback(this.stream)
    if (removed > 0) {
      this.tracker.markChanged()
    }
    return removed
  }

  // The `xtrim` event of an XADD that trimmed: a second announcement for the
  // write its `xadd` event already published, so markCommitted().
  announceTrim(): void {
    this.tracker.markCommitted()
  }

  deleteEntries(
    targets: readonly StreamId[],
    onDelete: (entry: RedisStreamEntry) => void,
  ): number {
    let count = 0
    for (const target of targets) {
      const idx = firstEntryFrom(this.stream, target)
      const entry = this.stream.entries[idx]
      if (entry && compareStreamId(entry.id, target) === 0) {
        onDelete(entry)
        deleteFromNodes(streamNodes(this.stream), idx)
        this.stream.entries.splice(idx, 1)
        count++
      }
    }

    if (count > 0) {
      this.tracker.markChanged()
    }
    return count
  }

  // XACK. Clearing pending entries mutates the live group in place (the stream
  // key already exists); real Redis neither announces a PEL change nor dirties
  // a WATCH on the stream key for it, but propagates it: markPropagated().
  ack(group: RedisStreamConsumerGroup, ids: readonly StreamId[]): number {
    let count = 0
    for (const id of ids) {
      if (group.pending.delete(streamIdKey(id))) count++
    }
    if (count > 0) this.tracker.markPropagated()
    return count
  }

  // XSETID. The stream already exists (the command rejects a missing key).
  // Real Redis announces a last-id change (`xsetid`) but does not touch a
  // WATCH on the stream key, so markCommitted(), not markChanged().
  setId(
    id: StreamId,
    options: { entriesAdded: bigint | null; maxDeletedId: StreamId | null },
  ): void {
    this.stream.lastId = cloneStreamId(id)
    if (options.entriesAdded !== null) {
      this.stream.entriesAdded = options.entriesAdded
    }
    if (options.maxDeletedId !== null) {
      this.stream.maxDeletedEntryId = cloneStreamId(options.maxDeletedId)
    }
    this.tracker.markCommitted()
  }

  // XGROUP SETID. Consumer-group metadata changes are announced but do not
  // dirty a WATCH on the stream key in real Redis: markCommitted(), never
  // markChanged().
  setGroupId(
    group: RedisStreamConsumerGroup,
    lastDeliveredId: StreamId,
    entriesRead: bigint | null,
  ): void {
    group.lastDeliveredId = cloneStreamId(lastDeliveredId)
    group.entriesRead = entriesRead
    delete group.replicaEntriesRead
    this.tracker.markCommitted()
  }

  // XREADGROUP for a single stream. Returns the delivered entries (fields === null
  // marks a history entry that was deleted from the stream) for the command to
  // shape into a reply. Delivering messages / advancing the PEL does not dirty a
  // WATCH on the stream key in real Redis, but is propagated (as XCLAIM /
  // XGROUP SETID), and so is creating the consumer (XGROUP CREATECONSUMER).
  // A history read (any id but `>`) bumps the delivery count and resets the
  // delivery time of each re-delivered entry still in the stream (a deleted
  // one keeps its NACK), in place and without propagating, as real Redis does.
  readGroup(
    group: RedisStreamConsumerGroup,
    consumerName: Buffer,
    id: StreamId | '>',
    options: {
      count: number | null
      noack: boolean
      lagRules: StreamLagRules
      // Whether a delivery propagates the group's last id and read counter as
      // XGROUP SETID; its XCLAIMs carry the last id alone.
      propagatesGroupId: boolean
      // Whether a replica announces a consumer the delivery creates on it.
      announcesConsumer: boolean
    },
    now: number,
  ): StreamDelivery[] {
    // Every read refreshes the consumer's seen time (XINFO `idle`); only
    // delivering new entries (`>`) refreshes its active time (`inactive`),
    // as in real Redis 7.2+. A history read or an empty read does not.
    const consumerId = consumerName.toString('hex')
    if (!group.consumers.has(consumerId)) this.tracker.markPropagated()
    const consumer = ensureConsumer(group, consumerName, now)
    const { count, noack } = options
    const delivered: StreamDelivery[] = []
    const limited = count !== null && count > 0

    if (id === '>') {
      const { entries } = this.stream
      const { entriesRead } = group
      const start = firstEntryAfter(this.stream, group.lastDeliveredId)
      for (let i = start; i < entries.length; i++) {
        const entry = entries[i]
        delivered.push({ id: entry.id, fields: entry.fields })
        group.entriesRead = streamEntriesReadAfterDelivery(
          this.stream,
          group,
          entry.id,
          options.lagRules,
        )
        group.lastDeliveredId = cloneStreamId(entry.id)

        if (!noack) {
          group.pending.set(streamIdKey(entry.id), {
            id: cloneStreamId(entry.id),
            consumerId,
            deliveredAt: now,
            deliveryCount: 1,
          })
        }

        if (limited && delivered.length >= count) break
      }
      if (delivered.length > 0) {
        consumer.activeAt = now
        this.tracker.markPropagated()
        this.propagateConsumer(consumer, options.announcesConsumer)
        if (options.propagatesGroupId) {
          delete group.replicaEntriesRead
          this.announceOnReplica('xgroup-setid')
        } else if (group.replicaEntriesRead === undefined) {
          group.replicaEntriesRead = entriesRead
        }
      }
      return delivered
    }

    for (const pending of pendingEntriesSorted(group)) {
      if (pending.consumerId !== consumerId) continue
      if (compareStreamId(pending.id, id) <= 0) continue

      const entry = findEntry(this.stream, pending.id)
      if (entry) {
        delivered.push({ id: entry.id, fields: entry.fields })
        // Re-delivery: real Redis bumps the NACK in place, not propagated.
        pending.deliveredAt = now
        pending.deliveryCount = addInt64(pending.deliveryCount, 1)
      } else {
        delivered.push({ id: pending.id, fields: null })
      }

      if (limited && delivered.length >= count) break
    }
    return delivered
  }

  // XCLAIM. Returns the claimed entries for the command to shape into a reply
  // (justId vs full; fields === null is a deleted entry claimed on 6.2).
  // Reassigning pending ownership does not dirty a WATCH on the stream key in
  // real Redis; it is propagated (markPropagated()) like XREADGROUP's.
  claim(
    group: RedisStreamConsumerGroup,
    consumerName: Buffer,
    ids: readonly StreamId[],
    options: {
      minIdleMs: number
      idleMs: number | null
      timeMs: number | null
      retryCount: Int64 | null
      force: boolean
      justId: boolean
      lastId: StreamId | null
      // 7.2+: create / refresh the consumer before claiming anything. Earlier
      // versions look an existing one up at the first claim and leave a
      // missing one for the caller to create once something was claimed.
      eagerConsumer: boolean
      // 7.0+: a pending entry whose stream entry is gone is dropped from the
      // PEL; 6.2 claims it like any other.
      dropDeleted: boolean
      // See readGroup().
      announcesConsumer: boolean
    },
    now: number,
  ): ClaimedEntry[] {
    const consumerId = consumerName.toString('hex')
    if (options.eagerConsumer && !group.consumers.has(consumerId)) {
      this.tracker.markPropagated()
    }
    let consumer = options.eagerConsumer
      ? ensureConsumer(group, consumerName, now)
      : null
    // A LASTID behind the group's last-delivered id is ignored. It goes to the
    // replicas with an entry's XCLAIM, else as XGROUP SETID, which brings them
    // the read counter too.
    let propagatesLastId = false
    if (
      options.lastId &&
      compareStreamId(options.lastId, group.lastDeliveredId) > 0
    ) {
      group.lastDeliveredId = cloneStreamId(options.lastId)
      this.tracker.markPropagated()
      propagatesLastId = true
    }

    const claimed: ClaimedEntry[] = []
    for (const id of ids) {
      const pendingId = streamIdKey(id)
      const entry = findEntry(this.stream, id)
      let pending = group.pending.get(pendingId)

      if (!entry && options.dropDeleted) {
        if (group.pending.delete(pendingId)) {
          this.tracker.markPropagated()
          propagatesLastId = false
        }
        continue
      }

      // FORCE puts an existing entry missing from the PEL there, as one
      // delivery that has no owner yet, so the minimum idle time does not
      // apply to it.
      let forced = false
      if (!pending && options.force && entry) {
        pending = {
          id: cloneStreamId(id),
          consumerId,
          deliveredAt: now,
          deliveryCount: 1,
        }
        group.pending.set(pendingId, pending)
        forced = true
      }

      if (!pending) continue
      if (!forced && now - pending.deliveredAt < options.minIdleMs) continue

      if (!consumer) {
        consumer = group.consumers.get(consumerId) ?? null
        if (consumer) consumer.seenAt = now
      }
      pending.consumerId = consumerId
      pending.deliveredAt =
        options.timeMs ?? (options.idleMs !== null ? now - options.idleMs : now)
      if (options.retryCount !== null) {
        pending.deliveryCount = options.retryCount
      } else if (!options.justId) {
        pending.deliveryCount = addInt64(pending.deliveryCount, 1)
      }

      claimed.push({ id: cloneStreamId(id), fields: entry?.fields ?? null })
    }
    if (claimed.length > 0) {
      this.tracker.markPropagated()
      if (consumer) {
        consumer.activeAt = now
        this.propagateConsumer(consumer, options.announcesConsumer)
      }
    } else if (propagatesLastId) {
      delete group.replicaEntriesRead
      this.announceOnReplica('xgroup-setid')
    }
    return claimed
  }

  // XAUTOCLAIM, following real Redis' scan of the PEL from `start`: at most
  // `count * 10` pending entries are examined and at most `count` answered.
  // Returns the next cursor (the pending entry after the last one examined,
  // 0-0 at the end), the claimed entries, and the ids of pending entries
  // dropped because their stream entry was gone. Does not dirty a WATCH on the
  // stream key in real Redis, but is propagated (markPropagated()).
  autoClaim(
    group: RedisStreamConsumerGroup,
    consumerName: Buffer,
    options: {
      minIdleMs: number
      start: StreamId
      count: number
      // At most this many pending entries are examined (COUNT * 10, see
      // xautoclaim.ts).
      attempts: number
      justId: boolean
      // 7.0+: drop a deleted entry from the PEL (it counts towards `count`);
      // 6.2 claims it and answers nil for it.
      cleanDeletedEntries: boolean
      // See claim().
      eagerConsumer: boolean
      announcesConsumer: boolean
    },
    now: number,
  ): AutoClaimResult {
    const consumerId = consumerName.toString('hex')
    if (options.eagerConsumer && !group.consumers.has(consumerId)) {
      this.tracker.markPropagated()
    }
    let consumer = options.eagerConsumer
      ? ensureConsumer(group, consumerName, now)
      : null
    const claimed: AutoClaimedEntry[] = []
    const deleted: StreamId[] = []
    const candidates = pendingEntriesSorted(group).filter(
      pending => compareStreamId(pending.id, options.start) >= 0,
    )

    let attempts = options.attempts
    let remaining = options.count
    let index = 0
    for (; index < candidates.length; index++) {
      if (attempts <= 0 || remaining <= 0) break
      attempts--
      const pending = candidates[index]
      const entry = findEntry(this.stream, pending.id)

      if (!entry && options.cleanDeletedEntries) {
        group.pending.delete(streamIdKey(pending.id))
        deleted.push(pending.id)
        remaining--
        continue
      }

      if (now - pending.deliveredAt < options.minIdleMs) continue

      if (!consumer) {
        consumer = group.consumers.get(consumerId) ?? null
        if (consumer) consumer.seenAt = now
      }
      pending.consumerId = consumerId
      pending.deliveredAt = now
      if (!options.justId)
        pending.deliveryCount = addInt64(pending.deliveryCount, 1)
      claimed.push({ id: pending.id, fields: entry?.fields ?? null })
      remaining--
    }

    const next = candidates[index]
    const nextStartId = next ? cloneStreamId(next.id) : MIN_ID
    if (claimed.length > 0 && consumer) {
      consumer.activeAt = now
      this.propagateConsumer(consumer, options.announcesConsumer)
    }
    if (claimed.length > 0 || deleted.length > 0) {
      this.tracker.markPropagated()
    }
    return { nextStartId, claimed, deleted }
  }

  // An entry went to the consumer, so the replicas learn of one that was not
  // propagated when it was created.
  private propagateConsumer(
    consumer: RedisStreamConsumer,
    announced: boolean,
  ): void {
    if (!consumer.unpropagated) return
    delete consumer.unpropagated
    if (announced) this.announceOnReplica('xgroup-createconsumer')
  }

  // XGROUP CREATE. Adding a group does not dirty a WATCH on an existing stream
  // key in real Redis, but XGROUP CREATE ... MKSTREAM can create a brand-new
  // key that still must be persisted (and, as a key creation, does dirty the
  // WATCH). markCommitted() commits the value while letting
  // RedisDatabase.update decide the dirty signal based on whether the key
  // already existed.
  addGroup(groupId: string, group: RedisStreamConsumerGroup): void {
    this.stream.groups.set(groupId, group)
    this.tracker.markCommitted()
  }

  // XGROUP DESTROY. In-place change to an existing stream key; real Redis
  // announces it without dirtying a WATCH on the stream key, so markCommitted().
  deleteGroup(groupId: string): boolean {
    if (!this.stream.groups.delete(groupId)) {
      return false
    }
    this.tracker.markCommitted()
    return true
  }

  // XGROUP CREATECONSUMER. In-place change to an existing stream key; real
  // Redis announces it without dirtying a WATCH, so markCommitted().
  addConsumer(
    group: RedisStreamConsumerGroup,
    consumerId: string,
    consumer: RedisStreamConsumer,
  ): boolean {
    if (group.consumers.has(consumerId)) {
      return false
    }

    group.consumers.set(consumerId, consumer)
    this.tracker.markCommitted()
    return true
  }

  // A consumer XREADGROUP / XCLAIM / XAUTOCLAIM create on a profile that does
  // not announce it (6.2, see `stream.implicit-consumer-event`): still
  // propagated to replicas, as XGROUP CREATECONSUMER, but published nowhere.
  addConsumerSilently(
    group: RedisStreamConsumerGroup,
    consumerId: string,
    consumer: RedisStreamConsumer,
  ): boolean {
    if (group.consumers.has(consumerId)) {
      return false
    }

    group.consumers.set(consumerId, consumer)
    this.tracker.markPropagated()
    return true
  }

  // XGROUP DELCONSUMER. In-place change to an existing stream key; real Redis
  // announces it without dirtying a WATCH, so markCommitted(). The replicas
  // have no consumer that was not propagated, so they announce nothing for it,
  // unless `announcesMissing`: 6.2 publishes the event for any name, on the
  // master too (redis@6.2.14 t_stream.c:2494-2501, #813).
  deleteConsumer(
    group: RedisStreamConsumerGroup,
    consumerId: string,
    announcesMissing: boolean,
  ): number {
    const consumer = group.consumers.get(consumerId)
    if (!consumer) {
      if (announcesMissing) this.tracker.markCommitted()
      return 0
    }
    group.consumers.delete(consumerId)
    this.tracker.markCommitted()
    if (consumer.unpropagated && !announcesMissing) this.announceOnReplica()

    let removedPending = 0
    for (const [pendingId, pending] of Array.from(group.pending)) {
      if (pending.consumerId !== consumerId) continue
      group.pending.delete(pendingId)
      removedPending++
    }
    return removedPending
  }
}

export class TrackedVectorSetData {
  constructor(
    private readonly set: RedisVectorSetData,
    private readonly tracker: KeyspaceMutationTracker,
  ) {}

  /**
   * Adds `element`, or replaces its vector, and says whether it is new. As in
   * `vectorSetInsert()`, an existing one keeps its attributes when none are
   * given and loses them to empty ones, which a new one is given as they are.
   */
  put(element: Buffer, vector: EncodedVector, attributes?: Buffer): boolean {
    const id = element.toString('hex')
    const existing = this.set.elements.get(id)
    const kept = attributes ?? existing?.attributes
    // Replacing a vector makes a new node, which joins the list as the newest.
    this.set.elements.delete(id)
    this.set.elements.set(id, {
      element,
      nodeId: ++this.set.lastNodeId,
      ...vector,
      ...(kept && (!existing || kept.length > 0) && { attributes: kept }),
    })
    this.tracker.markChanged()
    return !existing
  }

  delete(element: Buffer): void {
    this.set.elements.delete(element.toString('hex'))
    this.tracker.markChanged()
  }

  /** Empty `attributes` remove what the element has. */
  setAttributes(element: Buffer, attributes: Buffer): void {
    const entry = this.set.elements.get(element.toString('hex'))
    if (!entry) return
    if (attributes.length > 0) entry.attributes = attributes
    else delete entry.attributes
    this.tracker.markChanged()
  }
}

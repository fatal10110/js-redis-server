import { parseInt64 } from '../core/int64'
import type { RedisSetData, StoredView } from './data-types'

// Real Redis stores a set of integers as an intset, which keeps its members
// sorted by value; any other set is a listpack (insertion order) or, when
// large, a hashtable (no defined order). SMEMBERS, SSCAN, SORT and every
// other reader walk the set in that storage order (#504).
//
// The mock keeps a set's `members` Map in exactly that order: ascending by
// value while `intset` is true, insertion order otherwise — a hashtable's
// order is undefined, so insertion order is as good an answer as any. The
// `hashtable` flag tells it from a listpack for SSCAN, which pages only a
// hashtable (#657). The helpers below mirror the conversions in Redis's
// t_set.c, so a set changes encoding at the same moments a real one does.

export type SetEncoding = 'intset' | 'listpack' | 'hashtable'

/** The part of the server configuration that decides a set's encoding. */
export type SetEncodingRules = {
  /** `set-max-intset-entries`: an intset holding more converts away. */
  readonly maxIntsetEntries: number
  /**
   * Redis 7.2 / Valkey 7.2 added listpack sets and, with them, a size hint:
   * SADD creates a key as an intset only when the number of members it was
   * given fits the intset limit, and converts an existing intset away before
   * adding more members than the limit. SPOP's rebuild of a large pop also
   * creates a listpack, rather than an intset, from a non-intset set. Before
   * 7.2 there is no hint, the rebuilt set starts from its first member, and
   * every set that is not an intset is a hashtable.
   */
  readonly listpack: boolean
  /** `set-max-listpack-entries`: a listpack never holds more. */
  readonly maxListpackEntries: number
  /** `set-max-listpack-value`: the longest member a listpack holds. */
  readonly maxListpackValue: number
}

export const DEFAULT_SET_ENCODING_RULES: SetEncodingRules = {
  maxIntsetEntries: 512,
  listpack: true,
  maxListpackEntries: 128,
  maxListpackValue: 64,
}

/** The encoding a real server would hold `set` in. */
export function setEncoding(set: StoredView<RedisSetData>): SetEncoding {
  if (set.intset) return 'intset'
  return set.hashtable ? 'hashtable' : 'listpack'
}

function setSetEncoding(set: RedisSetData, encoding: SetEncoding): void {
  set.intset = encoding === 'intset'
  set.hashtable = encoding === 'hashtable'
}

/**
 * The value an intset would store `member` as, or null when it is not one:
 * `string2ll()` takes no sign but '-', no leading zeros, no "-0", and only
 * the 64-bit signed range.
 */
export function intsetValue(member: Buffer): bigint | null {
  if (member.length === 0 || member.length > 20) return null
  return parseInt64(member.toString('latin1')) ?? null
}

/** `intsetMaxEntries()`: the configured limit, capped at 2^30. */
function intsetLimit(rules: SetEncodingRules): number {
  return Math.min(rules.maxIntsetEntries, 2 ** 30)
}

/**
 * `setTypeCreate()` / `setTypeMaybeConvert()`, which SADD and SMOVE run before
 * adding `sizeHint` members starting with `first`. A new (empty) set starts
 * as an intset when `first` is an integer; from 7.2 only when `sizeHint`
 * also fits the intset limit, and otherwise as a listpack when it fits that
 * limit. From 7.2 an existing intset or listpack about to receive more
 * members than its limit converts to a hashtable up front.
 */
export function prepareSetForAdd(
  set: RedisSetData,
  first: Buffer,
  sizeHint: number,
  rules: SetEncodingRules,
): void {
  if (set.members.size === 0) {
    if (
      intsetValue(first) !== null &&
      (!rules.listpack || sizeHint <= rules.maxIntsetEntries)
    ) {
      setSetEncoding(set, 'intset')
      return
    }
    const listpack = rules.listpack && sizeHint <= rules.maxListpackEntries
    setSetEncoding(set, listpack ? 'listpack' : 'hashtable')
    return
  }

  if (!rules.listpack) return
  const limit = set.intset ? rules.maxIntsetEntries : rules.maxListpackEntries
  if (sizeHint > limit) setSetEncoding(set, 'hashtable')
}

/**
 * `setTypeAdd()`: adds `member` unless present. An intset takes an integer in
 * value order and converts to a hashtable once it holds more than the intset
 * limit; a non-integer converts it, to a listpack if everything fits one,
 * keeping the integers in their sorted order ahead of the new member. Any
 * other set appends, a listpack that cannot hold the member becoming a
 * hashtable.
 */
export function addSetMember(
  set: RedisSetData,
  member: Buffer,
  rules: SetEncodingRules,
): boolean {
  const hex = member.toString('hex')
  if (set.members.has(hex)) return false

  if (!set.intset) {
    if (!listpackTakes(set, member, rules)) setSetEncoding(set, 'hashtable')
    set.members.set(hex, member)
    return true
  }

  const value = intsetValue(member)
  if (value === null) {
    const listpack =
      listpackTakes(set, member, rules) && intsetFitsListpack(set, rules)
    setSetEncoding(set, listpack ? 'listpack' : 'hashtable')
    set.members.set(hex, member)
    return true
  }

  insertInValueOrder(set, hex, member, value)
  if (set.members.size > intsetLimit(rules)) {
    setSetEncoding(set, 'hashtable')
  }
  return true
}

/** Whether a set kept as a listpack may take `member` as a new one. */
function listpackTakes(
  set: RedisSetData,
  member: Buffer,
  rules: SetEncodingRules,
): boolean {
  return (
    !set.hashtable &&
    rules.listpack &&
    set.members.size < rules.maxListpackEntries &&
    member.length <= rules.maxListpackValue
  )
}

/** Whether an intset's longest integer fits `set-max-listpack-value`. */
function intsetFitsListpack(
  set: RedisSetData,
  rules: SetEncodingRules,
): boolean {
  for (const member of set.members.values()) {
    if (member.length > rules.maxListpackValue) return false
  }
  return true
}

/**
 * SPOP's rebuild from 7.2: the few survivors of a set that is not an intset
 * are added one by one to a new listpack, so a hashtable they fit in no
 * longer is one.
 */
export function rebuildAsListpack(
  set: RedisSetData,
  rules: SetEncodingRules,
): void {
  let fits = set.members.size <= rules.maxListpackEntries
  for (const member of set.members.values()) {
    if (!fits) break
    fits = member.length <= rules.maxListpackValue
  }
  setSetEncoding(set, fits ? 'listpack' : 'hashtable')
}

/**
 * Inserts an integer into an intset's value order. A Map only appends, so an
 * insert anywhere else rebuilds it: O(n), fine at the default limit of 512.
 * The position is found by binary search, parsing O(log n) members.
 */
function insertInValueOrder(
  set: RedisSetData,
  hex: string,
  member: Buffer,
  value: bigint,
): void {
  const entries = Array.from(set.members)
  const last = entries[entries.length - 1]
  if (!last || intsetValue(last[1])! < value) {
    set.members.set(hex, member)
    return
  }
  let low = 0
  let high = entries.length - 1
  while (low < high) {
    const mid = (low + high) >>> 1
    if (intsetValue(entries[mid][1])! < value) low = mid + 1
    else high = mid
  }
  const index = low
  entries.splice(index, 0, [hex, member])
  set.members.clear()
  for (const [entryHex, entryMember] of entries) {
    set.members.set(entryHex, entryMember)
  }
}

/**
 * `maybeConvertToIntset()`: a set whose members are all integers, and few
 * enough for an intset, becomes one, sorted by value.
 */
export function convertToIntsetIfPossible(
  set: RedisSetData,
  rules: SetEncodingRules,
): void {
  if (set.intset) return
  if (set.members.size > intsetLimit(rules)) return

  const numbered: Array<{ hex: string; member: Buffer; value: bigint }> = []
  for (const [hex, member] of set.members) {
    const value = intsetValue(member)
    if (value === null) return
    numbered.push({ hex, member, value })
  }
  numbered.sort((a, b) => (a.value < b.value ? -1 : a.value > b.value ? 1 : 0))
  set.members.clear()
  for (const entry of numbered) {
    set.members.set(entry.hex, entry.member)
  }
  setSetEncoding(set, 'intset')
}

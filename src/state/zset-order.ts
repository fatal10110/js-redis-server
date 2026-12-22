import type {
  RedisSortedSetData,
  RedisSortedSetMember,
  StoredView,
} from './data-types'
import { firstIndexWhere } from './sorted-search'

// A sorted set's `members` Map keeps insertion order, so rank, range and pop
// need the members sorted. That order is built on the first ordered read and
// then follows the writes, instead of being sorted again on every call (#690).
//
// It is kept beside the Map, not in the value: a copy of the value (`get*()`,
// COPY, an event) has a Map of its own, and so never a stale order. Every
// write to the Map of a stored set must go through `setZsetMember()` and
// `deleteZsetMember()`.

type RankOrder = {
  members: RedisSortedSetMember[]
  /** Writes followed since the order was last read. */
  unreadWrites: number
}

const rankOrders = new WeakMap<
  StoredView<RedisSortedSetData>['members'],
  RankOrder
>()

/**
 * Following a write moves part of the array, so a long run of writes nobody
 * reads between (a bulk load) drops the order; the next read sorts once.
 */
const MAX_UNREAD_WRITES = 1000

/** Rank order: by score, equal scores by raw bytes (memcmp), as Redis (#41). */
function compareMembers(
  a: RedisSortedSetMember,
  b: RedisSortedSetMember,
): number {
  return a.score !== b.score
    ? a.score - b.score
    : Buffer.compare(a.member, b.member)
}

function positionOf(
  sorted: readonly RedisSortedSetMember[],
  entry: RedisSortedSetMember,
): number {
  return firstIndexWhere(sorted, other => compareMembers(other, entry) >= 0)
}

/**
 * The members in rank order. This is the kept order itself, and the next write
 * to the set changes it: take what you need (`slice()`) before writing.
 */
export function getSortedMembers(
  zset: StoredView<RedisSortedSetData>,
): readonly RedisSortedSetMember[] {
  let order = rankOrders.get(zset.members)
  if (!order) {
    const members = Array.from(zset.members.values()).sort(compareMembers)
    order = { members, unreadWrites: 0 }
    rankOrders.set(zset.members, order)
  }
  order.unreadWrites = 0
  return order.members
}

/** The rank, from the lowest score, of `entry`, a member of `zset`. */
export function getMemberRank(
  zset: StoredView<RedisSortedSetData>,
  entry: RedisSortedSetMember,
): number {
  return positionOf(getSortedMembers(zset), entry)
}

/** Add a member, or replace the one stored under `hex`. */
export function setZsetMember(
  members: Map<string, RedisSortedSetMember>,
  hex: string,
  entry: RedisSortedSetMember,
): void {
  followWrite(members, members.get(hex), entry)
  members.set(hex, entry)
}

export function deleteZsetMember(
  members: Map<string, RedisSortedSetMember>,
  hex: string,
): boolean {
  followWrite(members, members.get(hex), undefined)
  return members.delete(hex)
}

function followWrite(
  members: Map<string, RedisSortedSetMember>,
  before: RedisSortedSetMember | undefined,
  after: RedisSortedSetMember | undefined,
): void {
  const order = rankOrders.get(members)
  if (!order) return
  if (++order.unreadWrites > MAX_UNREAD_WRITES) {
    rankOrders.delete(members)
    return
  }

  const sorted = order.members
  if (before) sorted.splice(positionOf(sorted, before), 1)
  if (after) sorted.splice(positionOf(sorted, after), 0, after)
}

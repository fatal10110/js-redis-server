import type { RedisListData, RedisListNode, StoredView } from './data-types'
import { LISTPACK_EMPTY_BYTES, listpackEntry } from './rdb/packed'

// Real Redis kept every list as a quicklist (a chain of ziplist / listpack
// nodes) until 7.2 / Valkey 7.2, which holds a small one as a single listpack.
// OBJECT ENCODING tells the two apart (#117), and which one a list has depends
// on its history: a listpack turns into a quicklist when a write would take it
// past `list-max-listpack-size`, and a quicklist turns back only once a
// removal leaves it with one node at half that limit or less.
//
// So a list also records its quicklist nodes (their length and size), changed
// the way quicklist.c changes them. A listpack is recorded as one node. The
// functions below mirror t_list.c and quicklist.c; each is called before the
// matching change to `values`, except where noted.

export type ListEncoding = 'listpack' | 'quicklist'

/** The part of the server configuration that decides a list's encoding. */
export type ListEncodingRules = {
  /** Redis 7.2 / Valkey 7.2: a small list is a listpack. */
  readonly listpack: boolean
  /** `list-max-listpack-size`: a node's length, or a size class if negative. */
  readonly maxListpackSize: number
  /** Redis 7.4 / Valkey 8.0: an element over the limit has a node of its own. */
  readonly plainLargeElements: boolean
}

export const DEFAULT_LIST_ENCODING_RULES: ListEncodingRules = {
  listpack: true,
  maxListpackSize: -2,
  plainLargeElements: true,
}

type Side = 'left' | 'right'

const OPTIMIZATION_LEVEL = [4096, 8192, 16384, 32768, 65536]
const SIZE_SAFETY_LIMIT = 8192
const SIZE_ESTIMATE_OVERHEAD = 8

/** `quicklistNodeNegFillLimit()`: the size limit a negative `fill` names. */
function nodeSizeLimit(fill: number): number {
  return OPTIMIZATION_LEVEL[Math.min(-fill - 1, OPTIMIZATION_LEVEL.length - 1)]
}

/** `quicklistNodeExceedsLimit()` for `list-max-listpack-size` `fill`. */
export function nodeExceedsLimit(
  fill: number,
  size: number,
  count: number,
): boolean {
  if (fill < 0) return size > nodeSizeLimit(fill)
  return size > SIZE_SAFETY_LIMIT || count > Math.max(fill, 1)
}

/** `isLargeElement()`: whether an element of `size` bytes needs a node. */
export function isLargeListElement(fill: number, size: number): boolean {
  return size > (fill < 0 ? nodeSizeLimit(fill) : SIZE_SAFETY_LIMIT)
}

/** The encoding a real server would hold `list` in. */
export function listEncoding(list: StoredView<RedisListData>): ListEncoding {
  return list.quicklist ? 'quicklist' : 'listpack'
}

/**
 * A list built at once from `values`: SORT's STORE, and RESTORE, which knows
 * the `nodes` too. It is filled as a quicklist, then becomes a listpack if it
 * has one node within the limit (LIST_CONV_AUTO).
 */
export function builtList(
  values: Buffer[],
  rules: ListEncodingRules,
  nodes?: RedisListNode[],
): RedisListData {
  const list = builtQuicklist(values, rules, nodes)
  if (list.nodes) convertIfFits(list, list.nodes, rules, 1)
  return list
}

/**
 * A quicklist filled with `values` and left as it is, however small: what
 * RESTORE makes of a list from before quicklists (RDB_TYPE_LIST_ZIPLIST).
 */
export function builtQuicklist(
  values: Buffer[],
  rules: ListEncodingRules,
  nodes?: RedisListNode[],
): RedisListData {
  const list: RedisListData = { type: 'list', values, quicklist: true }
  if (!rules.listpack) return list

  list.nodes = nodes ?? []
  if (!nodes) {
    for (const value of values) pushNode(list.nodes, value, 'right', rules)
  }
  return list
}

/** The node `values` make when a payload stores them together. */
export function packedListNode(values: readonly Buffer[]): RedisListNode {
  return {
    count: values.length,
    bytes: LISTPACK_EMPTY_BYTES + entriesBytes(values),
  }
}

/** A quicklist node holding one large element as it is. */
export function plainListNode(value: Buffer): RedisListNode {
  return { count: 1, bytes: value.length, plain: true }
}

/**
 * `listTypeTryConversionAppend()`: what a command about to add `added` does
 * first, before it knows whether it will (LINSERT without its pivot, LSET
 * with an index out of range).
 */
export function prepareListForAdd(
  list: RedisListData,
  added: readonly Buffer[],
  rules: ListEncodingRules,
): void {
  const nodes = trackedNodes(list, rules)
  if (!nodes || list.quicklist) return

  const bytes = added.reduce((sum, value) => sum + value.length, 0)
  const { count, bytes: size } = nodes[0] ?? emptyNode()
  if (
    nodeExceedsLimit(rules.maxListpackSize, size + bytes, count + added.length)
  ) {
    list.quicklist = true
  }
}

/** `listTypePush()`: records one pushed element. */
export function recordListPush(
  list: RedisListData,
  value: Buffer,
  side: Side,
  rules: ListEncodingRules,
): void {
  const nodes = trackedNodes(list, rules)
  if (!nodes) return

  if (list.quicklist) {
    pushNode(nodes, value, side, rules)
    return
  }
  if (nodes.length === 0) nodes.push(emptyNode())
  addToNode(nodes[0], value)
}

/** Records `values[index]` being replaced by `value` (LSET). */
export function recordListReplace(
  list: RedisListData,
  index: number,
  value: Buffer,
  rules: ListEncodingRules,
): void {
  const nodes = trackedNodes(list, rules)
  if (!nodes) return

  const { at, offset } = locate(nodes, index)
  const node = nodes[at]
  const large = list.quicklist === true && isLarge(value, rules)
  if (!node.plain && !large) {
    node.bytes += entryBytes(value) - entryBytes(list.values[index])
    return
  }
  if (node.plain) {
    if (large) {
      nodes[at] = plainListNode(value)
      return
    }
    insertNode(nodes, list, index, value, true, rules)
    nodes.splice(at, 1)
    return
  }

  // A large element splits the node it lands in.
  const start = index - offset
  const before = list.values.slice(start, index)
  const after = list.values.slice(index + 1, start + node.count)
  const split = [
    ...(before.length > 0 ? [packedListNode(before)] : []),
    plainListNode(value),
    ...(after.length > 0 ? [packedListNode(after)] : []),
  ]
  nodes.splice(at, 1, ...split)
  // quicklistReplaceEntry() merges only when the old node is still there,
  // which holds the elements up to the replaced one.
  if (before.length > 0) mergeAround(nodes, at + 1, rules)
}

/** Records `value` inserted next to `values[index]` (LINSERT). */
export function recordListInsert(
  list: RedisListData,
  index: number,
  value: Buffer,
  after: boolean,
  rules: ListEncodingRules,
): void {
  const nodes = trackedNodes(list, rules)
  if (!nodes) return

  if (list.quicklist) insertNode(nodes, list, index, value, after, rules)
  else addToNode(nodes[0], value)
}

/** Records the removal of `count` elements from `start` on. */
export function recordListRemoval(
  list: RedisListData,
  start: number,
  count: number,
  rules: ListEncodingRules,
): void {
  const nodes = trackedNodes(list, rules)
  if (!nodes) return

  let index = start
  let left = count
  while (left > 0) {
    const { at, offset } = locate(nodes, start)
    const node = nodes[at]
    const removed = Math.min(node.count - offset, left)
    if (removed === node.count) {
      nodes.splice(at, 1)
    } else {
      node.count -= removed
      node.bytes -= entriesBytes(list.values.slice(index, index + removed))
    }
    index += removed
    left -= removed
  }
}

/**
 * `listTypeTryConversion(LIST_CONV_SHRINKING)`, which a command runs once it
 * has removed or replaced elements.
 */
export function shrinkList(
  list: RedisListData,
  rules: ListEncodingRules,
): void {
  const nodes = trackedNodes(list, rules)
  if (nodes && list.quicklist) convertIfFits(list, nodes, rules, 2)
}

/**
 * The list's nodes, or null where lists are always quicklists. A list stored
 * without them (by a caller of the state API) gets those of a list built from
 * its values.
 */
function trackedNodes(
  list: RedisListData,
  rules: ListEncodingRules,
): RedisListNode[] | null {
  if (!rules.listpack) {
    list.quicklist = true
    return null
  }
  if (!list.nodes) {
    const built = builtList(list.values, rules)
    list.nodes = built.nodes ?? []
    list.quicklist = list.values.length > 0 && built.quicklist
  }
  return list.nodes
}

/** `listTypeTryConvertQuicklist()`, with the limits divided by `divisor`. */
function convertIfFits(
  list: RedisListData,
  nodes: readonly RedisListNode[],
  rules: ListEncodingRules,
  divisor: 1 | 2,
): void {
  if (nodes.length !== 1 || nodes[0].plain) return

  const fill = rules.maxListpackSize
  const [{ count, bytes }] = nodes
  const fits =
    fill < 0
      ? bytes <= nodeSizeLimit(fill) / divisor
      : count <= Math.floor(Math.max(fill, 1) / divisor)
  if (fits) list.quicklist = false
}

/** `quicklistPushHead()` / `quicklistPushTail()`. */
function pushNode(
  nodes: RedisListNode[],
  value: Buffer,
  side: Side,
  rules: ListEncodingRules,
): void {
  const end = side === 'left' ? nodes[0] : nodes[nodes.length - 1]
  if (addIfAllowed(end, value, rules)) return

  const node = singleNode(value, rules)
  if (side === 'left') nodes.unshift(node)
  else nodes.push(node)
}

/** `_quicklistInsert()` next to `list.values[index]`. */
function insertNode(
  nodes: RedisListNode[],
  list: RedisListData,
  index: number,
  value: Buffer,
  after: boolean,
  rules: ListEncodingRules,
): void {
  const { at, offset } = locate(nodes, index)
  const node = nodes[at]
  if (addIfAllowed(node, value, rules)) return

  const atEdge = after ? offset === node.count - 1 : offset === 0
  if (atEdge) {
    const neighbour = nodes[after ? at + 1 : at - 1]
    if (!addIfAllowed(neighbour, value, rules)) {
      nodes.splice(after ? at + 1 : at, 0, singleNode(value, rules))
    }
    return
  }

  // Split the node where the element goes.
  const start = index - offset
  const cut = after ? index + 1 : index
  const head = packedListNode(list.values.slice(start, cut))
  const tail = packedListNode(list.values.slice(cut, start + node.count))
  if (isLarge(value, rules)) {
    nodes.splice(at, 1, head, plainListNode(value), tail)
    return
  }
  addToNode(after ? tail : head, value)
  nodes.splice(at, 1, head, tail)
  mergeAround(nodes, after ? at : at + 1, rules)
}

/** `_quicklistMergeNodes()`. */
function mergeAround(
  nodes: RedisListNode[],
  center: number,
  rules: ListEncodingRules,
): void {
  const merge = (left: number): boolean => {
    const a = nodes[left]
    const b = nodes[left + 1]
    if (!a || !b || a.plain || b.plain) return false
    const count = a.count + b.count
    const bytes = a.bytes + b.bytes - LISTPACK_EMPTY_BYTES
    if (nodeExceedsLimit(rules.maxListpackSize, bytes, count)) return false
    nodes.splice(left, 2, { count, bytes })
    return true
  }

  if (merge(center - 2)) center--
  merge(center + 1)
  if (merge(center - 1)) center--
  merge(center)
}

/** Adds `value` to `node` if `_quicklistNodeAllowInsert()` lets it. */
function addIfAllowed(
  node: RedisListNode | undefined,
  value: Buffer,
  rules: ListEncodingRules,
): boolean {
  if (!node || node.plain || isLarge(value, rules)) return false

  const bytes = node.bytes + value.length + SIZE_ESTIMATE_OVERHEAD
  if (nodeExceedsLimit(rules.maxListpackSize, bytes, node.count + 1)) {
    return false
  }
  addToNode(node, value)
  return true
}

function isLarge(value: Buffer, rules: ListEncodingRules): boolean {
  return (
    rules.plainLargeElements &&
    isLargeListElement(rules.maxListpackSize, value.length)
  )
}

function singleNode(value: Buffer, rules: ListEncodingRules): RedisListNode {
  return isLarge(value, rules) ? plainListNode(value) : packedListNode([value])
}

function emptyNode(): RedisListNode {
  return packedListNode([])
}

function addToNode(node: RedisListNode, value: Buffer): void {
  node.count += 1
  node.bytes += entryBytes(value)
}

/** The node holding element `index`, and the element's place in it. */
function locate(
  nodes: readonly RedisListNode[],
  index: number,
): { at: number; offset: number } {
  let offset = index
  let at = 0
  while (offset >= nodes[at].count) {
    offset -= nodes[at].count
    at += 1
  }
  return { at, offset }
}

function entryBytes(value: Buffer): number {
  return listpackEntry(value).length
}

function entriesBytes(values: readonly Buffer[]): number {
  return values.reduce((sum, value) => sum + entryBytes(value), 0)
}

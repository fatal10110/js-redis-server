import type {
  RedisStreamData,
  RedisStreamEntry,
  RedisStreamNode,
  StoredView,
  StreamId,
} from './data-types'
import {
  LISTPACK_EMPTY_BYTES,
  listpackEntry,
  type PackedElement,
} from './rdb/packed'

// The listpack nodes a real server keeps a stream in (t_stream.c). `~`
// trimming only ever removes whole nodes, and where they start and end depends
// on the stream's history: a deleted entry stays in its node until the whole
// node goes, and still counts toward the node's size. So the layout is kept
// next to the entries instead of being derived from them.

/** Defaults of stream-node-max-entries / stream-node-max-bytes. */
export const STREAM_NODE_MAX_ENTRIES = 100
export const STREAM_NODE_MAX_BYTES = 4096

export const STREAM_ITEM_FLAG_DELETED = 1
export const STREAM_ITEM_FLAG_SAMEFIELDS = 2

/** The master entry opening a node: counters, then the first entry's fields. */
export function streamMasterElements(
  entry: StoredView<RedisStreamEntry>,
): PackedElement[] {
  const fields = streamFieldNames(entry)
  return [1n, 0n, BigInt(fields.length), ...fields, 0n]
}

/** What `streamAppendItem()` adds to a node's listpack for `entry`. */
export function streamEntryElements(
  master: { id: StreamId; fields: readonly Buffer[] },
  entry: StoredView<RedisStreamEntry>,
): PackedElement[] {
  const names = streamFieldNames(entry)
  const pairs = names.length
  const same =
    master.fields.length === pairs &&
    master.fields.every((field, i) => field.equals(names[i]))
  const elements: PackedElement[] = [
    BigInt(same ? STREAM_ITEM_FLAG_SAMEFIELDS : 0),
    BigInt.asIntN(64, entry.id.ms - master.id.ms),
    BigInt.asIntN(64, entry.id.seq - master.id.seq),
  ]
  if (same) {
    elements.push(...entry.fields.filter((_, i) => i % 2 === 1))
  } else {
    elements.push(BigInt(pairs), ...entry.fields)
  }
  elements.push(BigInt(same ? pairs + 3 : pairs * 2 + 4))
  return elements
}

export function streamFieldNames(
  entry: StoredView<RedisStreamEntry>,
): Buffer[] {
  return entry.fields.filter((_, i) => i % 2 === 0)
}

/**
 * The stream's nodes, for reading or for a mutation that keeps them in step
 * with `entries`. A stream stored without a layout, or whose entries were
 * replaced from outside, gets the one plain appends would have built.
 */
export function streamNodes(stream: RedisStreamData): RedisStreamNode[] {
  const nodes = stream.nodes
  if (nodes) {
    const live = nodes.reduce((sum, node) => sum + node.entries, 0)
    if (live === stream.entries.length) return nodes
  }

  const rebuilt: RedisStreamNode[] = []
  for (const entry of stream.entries) appendToNodes(rebuilt, entry)
  stream.nodes = rebuilt
  return rebuilt
}

/** Account for `entry`, just added at the end of the stream. */
export function appendToNodes(
  nodes: RedisStreamNode[],
  entry: RedisStreamEntry,
): void {
  let node = nodes[nodes.length - 1]
  if (!node || isNodeFull(node, entry)) {
    node = {
      masterId: { ms: entry.id.ms, seq: entry.id.seq },
      masterFields: streamFieldNames(entry).map(field => Buffer.from(field)),
      lastId: { ms: entry.id.ms, seq: entry.id.seq },
      entries: 1,
      deleted: 0,
      bytes: LISTPACK_EMPTY_BYTES + packedSize(streamMasterElements(entry)),
    }
    nodes.push(node)
  } else {
    setCounters(node, node.entries + 1, node.deleted)
  }

  node.bytes += packedSize(
    streamEntryElements(
      { id: node.masterId, fields: node.masterFields },
      entry,
    ),
  )
  node.lastId = { ms: entry.id.ms, seq: entry.id.seq }
}

/** Account for XDEL of the entry at `index` of the live entries. */
export function deleteFromNodes(nodes: RedisStreamNode[], index: number): void {
  let first = 0
  for (let i = 0; i < nodes.length; i++) {
    const node = nodes[i]
    if (index >= first + node.entries) {
      first += node.entries
      continue
    }

    if (node.entries === 1) {
      nodes.splice(i, 1)
    } else {
      markNodeEntriesDeleted(node, 1)
    }
    return
  }
}

/** Flag `count` of the node's live entries deleted; they keep their place. */
export function markNodeEntriesDeleted(
  node: RedisStreamNode,
  count: number,
): void {
  setCounters(node, node.entries - count, node.deleted + count)
}

function isNodeFull(node: RedisStreamNode, entry: RedisStreamEntry): boolean {
  const added = entry.fields.reduce((sum, part) => sum + part.length, 0)
  return (
    node.bytes + added >= STREAM_NODE_MAX_BYTES ||
    node.entries + node.deleted >= STREAM_NODE_MAX_ENTRIES
  )
}

/** The counters live in the listpack: a wider integer makes the node grow. */
function setCounters(
  node: RedisStreamNode,
  entries: number,
  deleted: number,
): void {
  node.bytes +=
    packedSize([BigInt(entries), BigInt(deleted)]) -
    packedSize([BigInt(node.entries), BigInt(node.deleted)])
  node.entries = entries
  node.deleted = deleted
}

function packedSize(elements: readonly PackedElement[]): number {
  return elements.reduce((sum, item) => sum + listpackEntry(item).length, 0)
}

import assert from 'node:assert/strict'
import { describe, test } from 'node:test'

import type { RedisListData } from '../src/state/data-types'
import type { KeyspaceMutationTracker } from '../src/state/keyspace'
import {
  builtList,
  DEFAULT_LIST_ENCODING_RULES,
  listEncoding,
  type ListEncodingRules,
} from '../src/state/list-encoding'
import { TrackedListData } from '../src/state/tracked-values'

// The quicklist model behind OBJECT ENCODING (#117), with nodes of up to four
// elements. The expected encodings are those of redis-server 7.2.4 / 7.4.4
// with `list-max-listpack-size 4`.
const FOUR: ListEncodingRules = {
  ...DEFAULT_LIST_ENCODING_RULES,
  maxListpackSize: 4,
}

const ignored = () => {}
const tracker: KeyspaceMutationTracker = {
  markChanged: ignored,
  markCommitted: ignored,
  markPropagated: ignored,
  announceOnReplica: ignored,
  record: ignored,
}

function letters(text: string): Buffer[] {
  return Array.from(text, letter => Buffer.from(letter))
}

function pushed(...pushes: string[]): {
  data: RedisListData
  list: TrackedListData
  nodes: () => number[]
} {
  const data: RedisListData = { type: 'list', values: [] }
  const list = new TrackedListData(data, tracker)
  for (const push of pushes) list.pushRight(letters(push), FOUR)
  return {
    data,
    list,
    nodes: () => data.nodes?.map(node => node.count) ?? [],
  }
}

describe('list encoding model (#117)', () => {
  test('a listpack over the limit becomes the first quicklist node', () => {
    const { data, list, nodes } = pushed('abcd')
    assert.equal(listEncoding(data), 'listpack')
    list.pushRight(letters('e'), FOUR)
    assert.equal(listEncoding(data), 'quicklist')
    assert.deepEqual(nodes(), [4, 1])
  })

  test('a quicklist becomes a listpack again at half the limit', () => {
    const { data, list, nodes } = pushed('abcd', 'e')
    list.pop('right', FOUR)
    assert.deepEqual(nodes(), [4])
    assert.equal(listEncoding(data), 'quicklist')
    list.pop('left', FOUR)
    assert.equal(listEncoding(data), 'quicklist')
    list.pop('left', FOUR)
    assert.equal(listEncoding(data), 'listpack')
  })

  test('two elements in two nodes stay a quicklist', () => {
    const { data, list, nodes } = pushed('abcd', 'e')
    list.trim(3, 4, {}, FOUR)
    assert.deepEqual(nodes(), [1, 1])
    assert.equal(listEncoding(data), 'quicklist')
    list.removeMatching(1, Buffer.from('d'), FOUR)
    assert.equal(listEncoding(data), 'listpack')
  })

  test('an insert into a full node splits it, then merges what fits', () => {
    const { list, nodes } = pushed('abcd', 'e')
    list.insertRelativeTo(Buffer.from('b'), Buffer.from('x'), 'after', FOUR)
    // [ab][xcd][e]: the last two fit one node.
    assert.deepEqual(nodes(), [2, 4])
  })

  test('a large element has a node of its own', () => {
    const { data, list, nodes } = pushed('abc')
    list.setAt(1, Buffer.alloc(8193), FOUR)
    assert.deepEqual(nodes(), [1, 1, 1])
    assert.equal(data.nodes?.[1].plain, true)
    list.setAt(1, Buffer.from('b'), FOUR)
    assert.equal(
      data.nodes?.some(node => node.plain),
      false,
    )
  })

  test('a replacement converts the list even without an element there', () => {
    for (const index of [-1, 1]) {
      const { data, list } = pushed('a')
      assert.equal(list.setAt(index, Buffer.alloc(8193), FOUR), false)
      assert.deepEqual(data.values, letters('a'))
      assert.equal(listEncoding(data), 'quicklist')
    }
  })

  test('a list built at once may use the whole limit', () => {
    assert.equal(listEncoding(builtList(letters('abcd'), FOUR)), 'listpack')
    assert.equal(listEncoding(builtList(letters('abcde'), FOUR)), 'quicklist')
  })

  test('every list is a quicklist before 7.2', () => {
    const rules = { ...FOUR, listpack: false }
    const data: RedisListData = { type: 'list', values: [] }
    const list = new TrackedListData(data, tracker)
    list.pushRight(letters('a'), rules)
    assert.equal(listEncoding(data), 'quicklist')
    assert.equal(data.nodes, undefined)
    assert.equal(listEncoding(builtList(letters('a'), rules)), 'quicklist')
  })
})

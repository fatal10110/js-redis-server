import assert from 'node:assert/strict'
import { describe, test } from 'node:test'

import { membersInLexRange, parseLexBoundArg } from '../src/commands/zsets/lex'
import type { RedisSortedSetData, ZsetEncoding } from '../src/state/data-types'

function zsetOf(
  encoding: ZsetEncoding,
  pairs: [number, string][],
): RedisSortedSetData {
  const members = new Map(
    pairs.map(([score, name]) => {
      const member = Buffer.from(name)
      return [member.toString('hex'), { member, score }]
    }),
  )
  return { type: 'zset', members, encoding }
}

function lexRange(
  zset: RedisSortedSetData,
  min: string,
  max: string,
  options?: Parameters<typeof membersInLexRange>[3],
): string[] {
  const bounds = [min, max].map(token => parseLexBoundArg(Buffer.from(token)))
  return membersInLexRange(zset, bounds[0]!, bounds[1]!, options).map(entry =>
    entry.member.toString(),
  )
}

// The listpack walk is checked against real servers in
// tests-integration/raw-tcp/lex-range-mixed-scores.test.ts. A real skiplist
// answers a mixed-score set differently from run to run, so what the mock
// answers there is its own choice, pinned here (#790).
describe('membersInLexRange by encoding', () => {
  const mixed: [number, string][] = [
    [1, 'm1'],
    [2, 'B'],
    [3, 'a'],
    [4, 'q'],
  ]
  const equal: [number, string][] = [
    [0, 'a'],
    [0, 'b'],
    [0, 'c'],
    [0, 'd'],
  ]

  test('a skiplist with mixed scores tests each member against both bounds', () => {
    const zset = zsetOf('skiplist', mixed)
    assert.deepEqual(lexRange(zset, '[a', '(z'), ['m1', 'a', 'q'])
    assert.deepEqual(lexRange(zset, '[a', '(z', { rev: true }), [
      'q',
      'a',
      'm1',
    ])
    assert.deepEqual(
      lexRange(zset, '[a', '(z', { limit: { offset: 1, count: 1 } }),
      ['a'],
    )
  })

  test('both encodings agree when every score is the same', () => {
    for (const encoding of ['listpack', 'skiplist'] as const) {
      const zset = zsetOf(encoding, equal)
      assert.deepEqual(lexRange(zset, '(a', '[c'), ['b', 'c'])
      assert.deepEqual(lexRange(zset, '(a', '[c', { rev: true }), ['c', 'b'])
      assert.deepEqual(
        lexRange(zset, '-', '+', { limit: { offset: 1, count: 2 } }),
        ['b', 'c'],
      )
      assert.deepEqual(lexRange(zset, '[c', '[a'), [])
      assert.deepEqual(lexRange(zset, '(b', '(b'), [])
      assert.deepEqual(lexRange(zset, '+', '-'), [])
    }
  })

  test('a range over the set does not reorder it', () => {
    const zset = zsetOf('listpack', mixed)
    lexRange(zset, '-', '+', { rev: true })
    assert.deepEqual(lexRange(zset, '-', '+'), ['m1', 'B', 'a', 'q'])
  })
})

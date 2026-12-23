import assert from 'node:assert'
import { describe, test } from 'node:test'
import { pqsort } from '../src/commands/pqsort'

type Item = { id: number; weight: number }

const byWeight = (a: Item, b: Item) => a.weight - b.weight

/** Deterministic, with many ties. */
function makeItems(length: number, weights: number): Item[] {
  let seed = length * 31 + weights
  return Array.from({ length }, (_, id) => {
    seed = (seed * 1103515245 + 12345) % 2147483648
    return { id, weight: seed % weights }
  })
}

describe('pqsort', () => {
  // The order of tied items is checked against real servers in
  // tests-integration/raw-tcp/partial-sort-order.test.ts.
  test('puts the weights of a full sort in the places asked for', () => {
    for (const length of [0, 1, 2, 6, 7, 8, 40, 41, 200]) {
      for (const weights of [1, 2, 5, 1000]) {
        const items = makeItems(length, weights)
        const sorted = items.slice().sort(byWeight)
        for (const [first, last] of [
          [0, length - 1],
          [0, Math.floor(length / 3)],
          [Math.floor(length / 2), length - 1],
          [Math.floor(length / 3), Math.floor(length / 2)],
        ]) {
          const partial = items.slice()
          pqsort(partial, byWeight, first, last)
          assert.deepStrictEqual(
            partial.slice(first, last + 1).map(item => item.weight),
            sorted.slice(first, last + 1).map(item => item.weight),
            `length ${length}, weights ${weights}, places ${first}..${last}`,
          )
          assert.deepStrictEqual(new Set(partial), new Set(items))
        }
      }
    }
  })

  test('keeps ties in order up to six items only', () => {
    const ids = (length: number) => {
      const items = makeItems(length, 1)
      pqsort(items, byWeight, 0, 2)
      return items.map(item => item.id)
    }
    assert.deepStrictEqual(ids(6), [0, 1, 2, 3, 4, 5])
    assert.deepStrictEqual(ids(10), [9, 1, 2, 3, 4, 5, 6, 7, 8, 0])
  })
})

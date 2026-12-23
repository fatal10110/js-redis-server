import assert from 'node:assert'
import { describe, test } from 'node:test'

import { cPow } from '../src/core/c-pow'

describe('cPow answers what glibc pow() does (#349)', () => {
  const cases: [base: number, exponent: number, result: number][] = [
    // `**` is off in the last bit for these.
    [5, -4, 0.0016],
    [10, -5, 0.00001],
    [10, 2.5, 316.22776601683796],
    // Exact, and halfway between two doubles.
    [9, 0.5, 3],
    [5, 23, 11920928955078124],
    // Signs.
    [-8, -3, -0.001953125],
    [-2, 4, 16],
    [-8, 1 / 3, NaN],
    // The ends of the range, and subnormal operands and results.
    [2, 1023.9, 1.6773070034857416e308],
    [2, 1024, Infinity],
    [-2, 1025, -Infinity],
    [2, -1074, 5e-324],
    [2, -1076, 0],
    [10, -320, 1e-320],
    [5e-324, 0.5, 2.2227587494850775e-162],
    // A base next to 1 takes a huge exponent.
    [1 + 2 ** -52, 2 ** 61, 2.2844135865396268e222],
    // Zero, infinite and NaN operands.
    [0, -1, Infinity],
    [-0, 3, -0],
    [NaN, 0, 1],
    [1, NaN, 1],
    [-1, -Infinity, 1],
    [0.5, Infinity, 0],
    [2, NaN, NaN],
  ]
  for (const [base, exponent, result] of cases) {
    test(`${base} to the power of ${exponent}`, () =>
      assert.strictEqual(cPow(base, exponent), result))
  }
})

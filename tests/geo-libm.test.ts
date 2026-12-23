import assert from 'node:assert'
import { describe, test } from 'node:test'
import { asin, atan2, cos, sin } from '../src/commands/geo/libm'

/**
 * Expected values are glibc 2.39's (through Python's math module), which gives
 * the distances of real servers built on glibc 2.36 and 2.41. The first four
 * rows of each table are arguments where V8's Math function is one digit off.
 */
type Row = readonly [x: number, expected: number]

const SIN: readonly Row[] = [
  [-0.37741051644514156, -0.3685144667096551],
  [-0.2286998119850323, -0.22671138181779804],
  [0.9302766341453639, 0.8017852915018632],
  [2.4056299852519345, 0.6713009817792485],
  [1e-5, 9.999999999833334e-6],
  [0.004567, 0.00456698412399118],
  [-2.9, -0.23924932921398243],
  [Math.PI / 2, 1],
  [Math.PI, 1.2246467991473532e-16],
]

const COS: readonly Row[] = [
  [-0.6146821213013909, 0.816956808455751],
  [2.432702755834934, -0.759085010699701],
  [-0.6904377278683955, 0.7709673110545159],
  [2.571405847851123, -0.8418001541097313],
  [0, 1],
  [1.4844, 0.08628888518727393],
  [Math.PI / 2, 6.123233995736766e-17],
  [Math.PI, -1],
]

const ASIN: readonly Row[] = [
  [0.9209263190491158, 1.1704506319311567],
  [0.9948839066571122, 1.469598879138055],
  [0.9640747737939594, 1.3019379452547029],
  [0.5220135092785935, 0.5492099270225849],
  [1e-6, 1.0000000000001666e-6],
  [0.9999999999999999, 1.5707963118937354],
  [1, Math.PI / 2],
]

const ATAN2: readonly (readonly [y: number, x: number, expected: number])[] = [
  [1.5353388270136517, -2.6331186499538823, 2.613701571863365],
  [2.700342418954703, 2.2878019239993126, 0.8679145698627151],
  [-2.3317020749943165, -1.1187061056707925, -2.0181382095395395],
  [-3.4079165621177854, 2.7040945003683348, -0.9000471031409801],
  [1, 1, 0.7853981633974483],
  [-1, -1, -2.356194490192345],
  [1e-5, -3, 3.1415893202564598],
  [0.5, 1e-9, 1.5707963247948966],
]

describe('geo libm', () => {
  test('sin, cos, asin and atan2 give the C library digits', () => {
    for (const [x, expected] of SIN) {
      assert.strictEqual(sin(x), expected, `sin(${x})`)
    }
    for (const [x, expected] of COS) {
      assert.strictEqual(cos(x), expected, `cos(${x})`)
    }
    for (const [x, expected] of ASIN) {
      assert.strictEqual(asin(x), expected, `asin(${x})`)
    }
    for (const [y, x, expected] of ATAN2) {
      assert.strictEqual(atan2(y, x), expected, `atan2(${y}, ${x})`)
    }
  })

  test('zero, infinities and out-of-range arguments', () => {
    assert.strictEqual(sin(0), 0)
    assert.strictEqual(sin(-0), -0)
    assert.strictEqual(asin(0), 0)
    assert.ok(Number.isNaN(asin(1.0000000000000002)))
    assert.ok(Number.isNaN(sin(Infinity)))
    assert.ok(Number.isNaN(cos(NaN)))
    assert.strictEqual(atan2(0, 1), 0)
    assert.strictEqual(atan2(-0, 1), -0)
    assert.strictEqual(atan2(0, -1), Math.PI)
    assert.strictEqual(atan2(-1, 0), -Math.PI / 2)
  })
})

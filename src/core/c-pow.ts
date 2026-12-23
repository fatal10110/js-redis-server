import { binaryToDouble } from './long-double-token'

/**
 * C `pow()`. JavaScript's `**` departs from it for a base of 1 or -1 with a NaN
 * or infinite exponent, and V8's is off in the last bit for 5 to 10% of the
 * operands (`10 ** -5` is not 0.00001). glibc's is within 0.52 of a unit in the
 * last place, so the correctly rounded power computed here is the same double
 * for all but about 0.2% of them (`10 ** 23`, whose exact value is next to the
 * middle of two doubles, is one of those).
 */
export function cPow(base: number, exponent: number): number {
  if (base === 1) return 1
  if (base === -1 && Math.abs(exponent) === Infinity) return 1
  // Zero, infinite and NaN operands and results are exact. A result in range
  // also bounds the exponent to about 2^63, so the numbers below stay small.
  const estimate = base ** exponent
  if (
    estimate === 0 ||
    exponent === 0 ||
    !Number.isFinite(base) ||
    !Number.isFinite(estimate)
  ) {
    return estimate
  }
  return Math.sign(estimate) * positivePower(Math.abs(base), exponent)
}

// Fixed-point numbers with this many bits after the point.
const FRACTION_BITS = 256
const ONE = 1n << BigInt(FRACTION_BITS)
// Those kept of the result: an exact power, or one halfway between two doubles,
// comes out as such rather than a hair below it.
const RESULT_BITS = 128
const LN2 = fixedLog(2n * ONE)

/** `2^(exponent * log2(base))`, for a finite, nonzero result. */
function positivePower(base: number, exponent: number): number {
  const { mantissa, scale } = decompose(base)
  const top = mantissa.toString(2).length - 1
  const log =
    fixedLog(shiftLeft(mantissa, FRACTION_BITS - top)) +
    BigInt(scale + top) * LN2

  const factor = decompose(Math.abs(exponent))
  const magnitude = shiftLeft(log * factor.mantissa, factor.scale)
  const product = exponent < 0 ? -magnitude : magnitude
  let binade = product / LN2
  if (product < binade * LN2) binade -= 1n

  const dropped = BigInt(FRACTION_BITS - RESULT_BITS)
  const result =
    (fixedExp(product - binade * LN2) + (1n << (dropped - 1n))) >> dropped
  return binaryToDouble(
    result,
    Number(binade) - RESULT_BITS,
    result.toString(2).length,
  )
}

/** A positive double as `mantissa * 2^scale`. */
function decompose(value: number): { mantissa: bigint; scale: number } {
  const view = new DataView(new ArrayBuffer(8))
  view.setFloat64(0, value)
  const bits = view.getBigUint64(0)
  const biased = Number(bits >> 52n)
  const fraction = BigInt.asUintN(52, bits)
  return biased === 0
    ? { mantissa: fraction, scale: -1074 }
    : { mantissa: fraction | (1n << 52n), scale: biased - 1075 }
}

function shiftLeft(value: bigint, bits: number): bigint {
  return bits >= 0 ? value << BigInt(bits) : value >> BigInt(-bits)
}

/** `ln(value)` of 1 to 2, as `2 * atanh((value - 1) / (value + 1))`. */
function fixedLog(value: bigint): bigint {
  const ratio = ((value - ONE) * ONE) / (value + ONE)
  const square = (ratio * ratio) / ONE
  let sum = 0n
  let term = ratio
  for (let n = 1n; term !== 0n; n += 2n) {
    sum += term / n
    term = (term * square) / ONE
  }
  return 2n * sum
}

/** `e^value` of 0 to ln(2), by its Taylor series. */
function fixedExp(value: bigint): bigint {
  let sum = 0n
  let term = ONE
  for (let n = 1n; term !== 0n; n++) {
    sum += term
    term = (term * value) / ONE / n
  }
  return sum
}

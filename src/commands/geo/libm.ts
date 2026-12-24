/**
 * sin / cos / asin / atan2 rounded like the C library Redis runs on (glibc).
 *
 * V8's Math.sin / cos / asin are off by one unit in the last place for 2-4% of
 * the arguments, and Math.atan2 for 17%, where glibc's are nearly always
 * correctly rounded, and STOREDIST stores every digit of the distance. These
 * compute the value in double-double arithmetic (about 106 bits) and round
 * once: they agree with glibc for 99.9% of the arguments. glibc itself rounds
 * the rest the other way, a known difference that is kept (docs/COMMANDS.md,
 * "Geo Commands").
 */

/** An unevaluated sum `hi + lo`, with `lo` below half a unit of `hi`. */
type DoubleDouble = readonly [hi: number, lo: number]

const ONE: DoubleDouble = [1, 0]

/** pi/2 in three parts. */
const HALF_PI_1 = 1.5707963267948966
const HALF_PI_2 = 6.123233995736766e-17
const HALF_PI_3 = -1.4973849048591833e-33

const SPLITTER = 2 ** 27 + 1

function twoSum(a: number, b: number): DoubleDouble {
  const hi = a + b
  const t = hi - a
  return [hi, a - (hi - t) + (b - t)]
}

function twoProduct(a: number, b: number): DoubleDouble {
  const hi = a * b
  const ta = SPLITTER * a
  const aHi = ta - (ta - a)
  const aLo = a - aHi
  const tb = SPLITTER * b
  const bHi = tb - (tb - b)
  const bLo = b - bHi
  return [hi, aHi * bHi - hi + aHi * bLo + aLo * bHi + aLo * bLo]
}

function add(a: DoubleDouble, b: DoubleDouble): DoubleDouble {
  const [s, e] = twoSum(a[0], b[0])
  const [t, f] = twoSum(a[1], b[1])
  const [u, v] = twoSum(s, e + t)
  return twoSum(u, v + f)
}

function multiply(a: DoubleDouble, b: DoubleDouble): DoubleDouble {
  const [p, e] = twoProduct(a[0], b[0])
  return twoSum(p, e + (a[0] * b[1] + a[1] * b[0]))
}

function divide(a: DoubleDouble, n: number): DoubleDouble {
  const quotient = a[0] / n
  const [p, e] = twoProduct(quotient, n)
  return twoSum(quotient, (a[0] - p - e + a[1]) / n)
}

function negate(a: DoubleDouble): DoubleDouble {
  return [-a[0], -a[1]]
}

/**
 * The Taylor series of sin (`first` = r, `n` = 2) or cos (`first` = 1,
 * `n` = 1): each term is the one before times -r^2 / (n * (n + 1)).
 */
function taylor(r: DoubleDouble, first: DoubleDouble, n: number): DoubleDouble {
  const factor = negate(multiply(r, r))
  let term = first
  let sum = first
  for (let i = n; Math.abs(term[0]) > Math.abs(sum[0]) * 1e-34; i += 2) {
    term = divide(multiply(term, factor), i * (i + 1))
    sum = add(sum, term)
  }
  return sum
}

/** sin(x + quarterTurns * pi/2) for |x| <= pi. */
function sine(x: number, quarterTurns: 0 | 1): DoubleDouble {
  const k = Math.round(x / HALF_PI_1)
  const near = twoSum(x - k * HALF_PI_1, -k * HALF_PI_2)
  const r = twoSum(near[0], near[1] - k * HALF_PI_3)

  const quadrant = (k + quarterTurns + 4) % 4
  const value = quadrant % 2 === 0 ? taylor(r, r, 2) : taylor(r, ONE, 1)
  return quadrant >= 2 ? negate(value) : value
}

export function sin(x: number): number {
  if (x === 0 || !(Math.abs(x) <= Math.PI)) return Math.sin(x)
  return sine(x, 0)[0]
}

export function cos(x: number): number {
  if (!(Math.abs(x) <= Math.PI)) return Math.cos(x)
  return sine(x, 1)[0]
}

export function asin(x: number): number {
  if (x === 0 || !(Math.abs(x) < 1)) return Math.asin(x)
  // One Newton step from V8's result, which is right to the last digit or so.
  const estimate = Math.asin(x)
  const error = add([x, 0], negate(sine(estimate, 0)))
  return estimate + error[0] / sine(estimate, 1)[0]
}

export function atan2(y: number, x: number): number {
  const estimate = Math.atan2(y, x)
  // On an axis the angle is a constant.
  if (x === 0 || y === 0 || !Number.isFinite(x) || !Number.isFinite(y)) {
    return estimate
  }
  // One Newton step, as in asin(): (x, y) turned back by the estimate is the
  // error left, times the length.
  const error = add(
    multiply([y, 0], sine(estimate, 1)),
    negate(multiply([x, 0], sine(estimate, 0))),
  )
  return estimate + error[0] / Math.hypot(x, y)
}

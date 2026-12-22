// Signed 64-bit integers, the C `long` / `long long` real Redis reads its
// integer arguments into. Every int64 argument goes through parseInt64(); the
// commands add their own bounds and error wording.

export const INT64_MAX = 2n ** 63n - 1n
export const INT64_MIN = -(2n ** 63n)

const SAFE_MAX = BigInt(Number.MAX_SAFE_INTEGER)
const SAFE_MIN = BigInt(Number.MIN_SAFE_INTEGER)

const INTEGER_TOKEN_PATTERN = /^(0|-?[1-9]\d*)$/

/** The integer spelling `string2ll` takes, whatever the magnitude. */
export function isIntegerToken(raw: string): boolean {
  return INTEGER_TOKEN_PATTERN.test(raw)
}

/**
 * Reads a token the way Redis' `string2ll` does (no `+`, no leading zeros, no
 * `-0`, no blanks, within INT64_MIN..INT64_MAX), or `undefined`.
 */
export function parseInt64(raw: string): bigint | undefined {
  if (!isIntegerToken(raw)) {
    return undefined
  }

  const value = BigInt(raw)
  return value < INT64_MIN || value > INT64_MAX ? undefined : value
}

/**
 * An int64 clamped to the safe integer range. Only for a number that bounds a
 * count or an index, which no collection is large enough to tell apart.
 */
export function clampInt64(value: bigint): number {
  if (value > SAFE_MAX) return Number.MAX_SAFE_INTEGER
  if (value < SAFE_MIN) return Number.MIN_SAFE_INTEGER
  return Number(value)
}

/**
 * An int64 that keeps its exact value: a number, or a bigint past the safe
 * integer range. Values made by {@link exactInt64} have one representation
 * each, so `===` works, and `<` / `>` compare the two kinds exactly.
 */
export type Int64 = number | bigint

export function exactInt64(value: bigint): Int64 {
  return value > SAFE_MAX || value < SAFE_MIN ? value : Number(value)
}

/** `value + delta` as C computes it on a `long long`: past the range it wraps. */
export function addInt64(value: Int64, delta: number): Int64 {
  return exactInt64(BigInt.asIntN(64, BigInt(value) + BigInt(delta)))
}

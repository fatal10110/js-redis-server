import type { CompatibilityProfile } from './compatibility'

/**
 * Redis's `stringmatchlen()` (redis@7.4.4 util.c:57-191). `nocase` folds ASCII
 * letters as its `nocase` argument does (`tolower()` on both sides, ranges
 * included): FUNCTION LIST LIBRARYNAME matches that way (redis@7.0.15
 * functions.c:543, #583).
 *
 * The empty string matches only the empty pattern, not even `*`: a command that
 * lists it for `*` skips the matcher for that pattern, as KEYS and SCAN do.
 *
 * Only the last `*` seen is ever retried. Real servers recurse per `*` but stop
 * the same way (`skipLongerMatches`), so the time is bounded by the pattern
 * length times the value length (#692).
 */
export function redisGlobMatch(
  pattern: Buffer,
  value: Buffer,
  profile: CompatibilityProfile,
  options: { nocase?: boolean } = {},
): boolean {
  if (value.length === 0) {
    return pattern.length === 0
  }

  const fold = options.nocase === true ? asciiToLower : identity
  const maxStarGroups = profile.has('glob.nesting-limit')
    ? MAX_STAR_GROUPS
    : Infinity
  let starGroups = 0
  let patternCursor = 0
  let valueCursor = 0
  // Where to resume after a mismatch: the pattern after the last `*`, and the
  // value position that `*` currently ends at.
  let retryPattern = -1
  let retryValue = 0

  while (valueCursor < value.length) {
    if (pattern[patternCursor] === STAR) {
      patternCursor = skipStars(pattern, patternCursor)
      if (patternCursor === pattern.length) {
        return true
      }

      starGroups++
      if (starGroups > maxStarGroups) {
        return false
      }

      retryPattern = patternCursor
      retryValue = valueCursor
      continue
    }

    const next = matchByte(pattern, patternCursor, value[valueCursor], fold)
    if (next !== -1) {
      patternCursor = next
      valueCursor++
      continue
    }

    if (retryPattern === -1) {
      return false
    }

    retryValue++
    patternCursor = retryPattern
    valueCursor = retryValue
  }

  return skipStars(pattern, patternCursor) === pattern.length
}

function skipStars(pattern: Buffer, index: number): number {
  let cursor = index
  while (pattern[cursor] === STAR) {
    cursor++
  }
  return cursor
}

/**
 * Matches one byte against the pattern element at `index`, which is not a `*`.
 * Returns the index of the next element, or -1 when the byte does not match.
 */
function matchByte(
  pattern: Buffer,
  index: number,
  value: number,
  fold: (byte: number) => number,
): number {
  if (index === pattern.length) {
    return -1
  }

  const token = pattern[index]
  if (token === QUESTION_MARK) {
    return index + 1
  }

  if (token === OPEN_BRACKET) {
    const characterClass = matchCharacterClass(pattern, index, value, fold)
    return characterClass.matches ? characterClass.nextPatternIndex : -1
  }

  const literal =
    token === BACKSLASH && index + 1 < pattern.length ? index + 1 : index
  return fold(pattern[literal]) === fold(value) ? literal + 1 : -1
}

function matchCharacterClass(
  pattern: Buffer,
  openBracketIndex: number,
  value: number,
  fold: (byte: number) => number,
): { matches: boolean; nextPatternIndex: number } {
  let patternCursor = openBracketIndex + 1
  let negated = false

  if (pattern[patternCursor] === CARET) {
    negated = true
    patternCursor++
  }

  let matches = false

  while (true) {
    if (pattern[patternCursor] === CLOSE_BRACKET) {
      break
    }

    if (patternCursor >= pattern.length) {
      patternCursor--
      break
    }

    if (
      pattern[patternCursor] === BACKSLASH &&
      patternCursor + 1 < pattern.length
    ) {
      patternCursor++
      if (fold(pattern[patternCursor]) === fold(value)) {
        matches = true
      }
    } else if (
      patternCursor + 2 < pattern.length &&
      pattern[patternCursor + 1] === DASH
    ) {
      let start = pattern[patternCursor]
      let end = pattern[patternCursor + 2]

      if (start > end) {
        const previousStart = start
        start = end
        end = previousStart
      }

      // Swapped before folding, as stringmatchlen() does.
      start = fold(start)
      end = fold(end)
      const folded = fold(value)
      if (folded >= start && folded <= end) {
        matches = true
      }

      patternCursor += 2
    } else if (fold(pattern[patternCursor]) === fold(value)) {
      matches = true
    }

    patternCursor++
  }

  return {
    matches: negated ? !matches : matches,
    nextPatternIndex: patternCursor + 1,
  }
}

function asciiToLower(byte: number): number {
  return byte >= 0x41 && byte <= 0x5a ? byte + 0x20 : byte
}

function identity(byte: number): number {
  return byte
}

/**
 * `if (nesting > 1000) return 0`: one level per run of `*` that does not end
 * the pattern.
 */
const MAX_STAR_GROUPS = 1000

const BACKSLASH = '\\'.charCodeAt(0)
const CARET = '^'.charCodeAt(0)
const CLOSE_BRACKET = ']'.charCodeAt(0)
const DASH = '-'.charCodeAt(0)
const OPEN_BRACKET = '['.charCodeAt(0)
const QUESTION_MARK = '?'.charCodeAt(0)
const STAR = '*'.charCodeAt(0)

import type { CompatibilityProfile } from './compatibility'

/**
 * Redis's `stringmatchlen()` (redis@7.4.4 util.c:57-191). `nocase` folds ASCII
 * letters as its `nocase` argument does (`tolower()` on both sides, ranges
 * included, but not an escaped class member): COMMAND LIST FILTERBY PATTERN,
 * CONFIG GET and FUNCTION LIST LIBRARYNAME match that way (redis@7.0.15
 * server.c:4933, config.c:984, functions.c:543, #583, #749).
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

  const nocase = options.nocase === true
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

    const next = matchByte(pattern, patternCursor, value[valueCursor], nocase)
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
  nocase: boolean,
): number {
  if (index === pattern.length) {
    return -1
  }

  const token = pattern[index]
  if (token === QUESTION_MARK) {
    return index + 1
  }

  if (token === OPEN_BRACKET) {
    const characterClass = matchCharacterClass(pattern, index, value, nocase)
    return characterClass.matches ? characterClass.nextPatternIndex : -1
  }

  const literal =
    token === BACKSLASH && index + 1 < pattern.length ? index + 1 : index
  return sameByte(pattern[literal], value, nocase) ? literal + 1 : -1
}

function matchCharacterClass(
  pattern: Buffer,
  openBracketIndex: number,
  value: number,
  nocase: boolean,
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
      // Compared as sent, even with nocase (redis@7.4.4 util.c:111-115).
      if (pattern[patternCursor] === value) {
        matches = true
      }
    } else if (
      patternCursor + 2 < pattern.length &&
      pattern[patternCursor + 1] === DASH
    ) {
      const from = signedChar(pattern[patternCursor])
      const to = signedChar(pattern[patternCursor + 2])

      // Ordered before folding, as stringmatchlen() does.
      const start = rangeOrder(Math.min(from, to), nocase)
      const end = rangeOrder(Math.max(from, to), nocase)
      const byte = rangeOrder(signedChar(value), nocase)
      if (byte >= start && byte <= end) {
        matches = true
      }

      patternCursor += 2
    } else if (sameByte(pattern[patternCursor], value, nocase)) {
      matches = true
    }

    patternCursor++
  }

  return {
    matches: negated ? !matches : matches,
    nextPatternIndex: patternCursor + 1,
  }
}

function sameByte(a: number, b: number, nocase: boolean): boolean {
  return nocase ? asciiToLower(a) === asciiToLower(b) : a === b
}

/** A byte as the C `char` the servers compare ranges with: 0xff is -1. */
function signedChar(byte: number): number {
  return byte >= 0x80 ? byte - 0x100 : byte
}

/**
 * Where a signed char sorts in a class range. With nocase it goes through
 * `tolower()`, which on the real servers (x86-64 images) returns -128..-2 as
 * 128..254 and keeps -1 (EOF): `[\xff-t]` spans -1..116, but `[\x80-t]` spans
 * 128..116 and matches nothing.
 */
function rangeOrder(char: number, nocase: boolean): number {
  if (!nocase) {
    return char
  }
  return char < -1 ? char + 0x100 : asciiToLower(char)
}

function asciiToLower(byte: number): number {
  return byte >= 0x41 && byte <= 0x5a ? byte + 0x20 : byte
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

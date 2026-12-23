import { equalsAscii } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import type { CompatibilityProfile } from '../core/compatibility'
import { formatTwoDecimals } from '../core/double-format'
import { parseLongDoubleMagnitude } from '../core/long-double-token'
import { errors, RedisCommandError } from '../core/redis-error'
import type { RedisResult } from '../core/redis-result'
import {
  parseClampedInt64Token,
  parseInt64Token,
  verbatimText,
} from './helpers'

/**
 * LOLWUT [VERSION version] [arg ...] (#338, lolwut.c `lolwutCommand()`): the
 * art of a server version, by default this one's, which takes the arguments;
 * the server version when there is none, whatever the arguments.
 *
 * Real art 5 and 6 is random. Here it is the canvas without the drawing, with
 * the size and the signature of the real one.
 */
export const lolwutCommand = defineCommand({
  name: 'lolwut',
  schema: t.object({ args: t.variadic(t.bulk()) }),
  flags: ['readonly', 'fast'],
  keys: () => [],
  execute: ({ args }, ctx) => {
    const { profile } = ctx.server
    let version = profile.version
    if (args.length >= 2 && equalsAscii(args[0], 'version')) {
      // Printed as an unsigned int.
      version = `${BigInt.asUintN(32, parseInt64Token(args[1]))}.0.0`
      args = args.slice(2)
    }

    // The tests real servers do on the text: x.9 is a preview of x + 1.
    if (/^(5\.(?!9)|4\.9)/.test(version)) return schotter(args, profile)
    if (/^(6\.(?!9)|5\.9)/.test(version)) return skyline(args, profile)
    if (!profile.has('lolwut.valkey9')) {
      return verbatimText(`Redis ver. ${profile.version}\n`)
    }
    if (version.startsWith('9')) return juliaSet(args, profile)
    return verbatimText(`Valkey ver.${profile.version}\n`)
  },
})

function signature(profile: CompatibilityProfile): string {
  const server = profile.has('lolwut.valkey9') ? 'Valkey' : 'Redis'
  return `${server} ver. ${profile.version}\n`
}

/** An optional integer argument, brought into `1..max`. */
function size(token: Buffer | undefined, byDefault: number, max: number) {
  const value = token ? parseClampedInt64Token(token) : byDefault
  return Math.min(Math.max(value, 1), max)
}

/** LOLWUT 5 [columns] [squares-per-row] [squares-per-col], in braille. */
function schotter(
  args: readonly Buffer[],
  profile: CompatibilityProfile,
): RedisResult {
  const columns = size(args[0], 66, 1000)
  const squaresPerRow = size(args[1], 8, 200)
  const squaresPerColumn = size(args[2], 12, 200)

  // `lwDrawSchotter()`: a character is 2 dots wide and 4 high.
  const width = columns * 2
  const padding = width > 4 ? 2 : 0
  const side = Math.fround((width - padding * 2) / squaresPerRow)
  const height = Math.trunc(
    Math.fround(Math.fround(side * squaresPerColumn) + padding * 2),
  )
  const row = `${'\u2800'.repeat(columns)}\n`
  // `renderCanvas()` ends no line whose first dot row is the canvas's last.
  const blankLine = height % 4 === 1 ? '' : '\n'
  return verbatimText(
    `${row.repeat(Math.ceil(height / 4))}${blankLine}Georg Nees - schotter, plotter on paper, 1968. ${signature(profile)}`,
  )
}

/** LOLWUT 6 [columns] [rows], in terminal colors: a white sky. */
function skyline(
  args: readonly Buffer[],
  profile: CompatibilityProfile,
): RedisResult {
  const columns = size(args[0], 80, 1000)
  const rows = size(args[1], 20, 1000)
  const row = `${'\x1b[0;97;107m \x1b[0m'.repeat(columns)}\n`
  return verbatimText(
    `${row.repeat(rows)}Dedicated to the 8 bit game developers of past and present.\n` +
      `Original 8 bit image from Plaguemon by hikikomori. ${signature(profile)}`,
  )
}

/** By the number of iterations a point takes to escape. */
const JULIA_CHARACTERS = ' .:-=+*%#&@'

/** Valkey's LOLWUT 9 [columns rows] [real imaginary], computed in floats. */
function juliaSet(
  args: readonly Buffer[],
  profile: CompatibilityProfile,
): RedisResult {
  if (args.length % 2 === 1 || args.length > 4) {
    throw new RedisCommandError(
      'Syntax error. Use: LOLWUT [columns rows] [real imaginary]',
    )
  }
  const columns = size(args[0], 80, 160)
  const rows = size(args[1], 40, 80)
  const real = juliaConstant(args[2])
  const imaginary = juliaConstant(args[3])

  const f = Math.fround
  let art = ''
  for (let row = 0; row < rows; row++) {
    const y = f(2 - f(f(4 * (row + 0.5)) / rows))
    for (let column = 0; column < columns; column++) {
      const x = f(-2 + f(f(4 * (column + 0.5)) / columns))
      art += JULIA_CHARACTERS[iterationsToEscape(x, y, real, imaginary)]
    }
    art += '\n'
  }
  return verbatimText(
    `${art}Ascii representation of Julia set with constant ${formatTwoDecimals(real)} + ${formatTwoDecimals(imaginary)}i\n` +
      `Don't forget to have fun! ${signature(profile)}`,
  )
}

function juliaConstant(token: Buffer | undefined): number {
  const value = token ? parseLongDoubleMagnitude(token) : Math.random() * 2 - 1
  if (value === undefined) throw errors.expectedFloat()
  return Math.fround(value)
}

/** `juliaSetIteration()`: a point that stays counts as the last character. */
function iterationsToEscape(
  x: number,
  y: number,
  real: number,
  imaginary: number,
): number {
  const f = Math.fround
  const last = JULIA_CHARACTERS.length - 1
  for (let i = 0; i < last; i++) {
    const nextX = f(f(f(x * x) - f(y * y)) + real)
    y = f(f(f(2 * x) * y) + imaginary)
    x = nextX
    if (f(f(x * x) + f(y * y)) > 4) return i
  }
  return last
}

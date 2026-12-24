import type { CompatibilityProfile } from '../../src/core/compatibility'

/**
 * Inputs the generator does not draw. The `unsafe` ones hang or crash a real
 * server, and the runner refuses to send them; what the others reply depends
 * on the machine or on a random choice no mask can hide.
 */
export type Exclusion = {
  unsafe?: true
  reason: string
  matches(
    name: string,
    args: readonly string[],
    profile: CompatibilityProfile,
  ): boolean
}

const RANDOM_PICKS = ['ZRANDMEMBER', 'HRANDFIELD', 'SRANDMEMBER']

function after(args: readonly string[], token: string): string | undefined {
  const index = args.findIndex(arg => arg.toUpperCase() === token)
  return index < 0 ? undefined : args[index + 1]
}

export const EXCLUSIONS: readonly Exclusion[] = [
  {
    // `ZRANDMEMBER z -9223372036854775807` (#726). A negative count asks for
    // that many elements, repeats included, so the server builds the reply
    // until it runs out of memory.
    unsafe: true,
    reason: 'a huge negative count hangs the server',
    matches: (name, args) =>
      RANDOM_PICKS.includes(name) && Number(args[2]) < -1000,
  },
  {
    // `HSETEX h EX 0 FIELDS 1 f v` leaves a missing key as an empty hash, and
    // `HRANDFIELD h` or `HRANDFIELD h -3` then crashes 9.0.0 (#808).
    unsafe: true,
    reason: 'a random field of an empty hash crashes Valkey 9.0',
    matches: (name, args, profile) =>
      name === 'HRANDFIELD' &&
      profile.has('hash.past-time-expires') &&
      !(Number(args[2]) >= 0),
  },
  {
    // `error({1,2})` crashes 7.0.15 (#726): the error handler expects a table
    // with an `err` field.
    unsafe: true,
    reason: 'a Lua error() with a table without err crashes 7.0',
    matches: (name, args) =>
      isScript(name) &&
      /\berror\s*\(\s*\{(?!\s*(err\s*=|\[\s*['"]err['"]))/.test(args[1] ?? ''),
  },
  {
    // `unpack({1},0,2147483647)` hangs or crashes 7.0.15 (#726).
    unsafe: true,
    reason: 'a Lua unpack over a huge range crashes 7.0',
    matches: (name, args) =>
      isScript(name) && /\bunpack\s*\([^)]*\d{7,}/.test(args[1] ?? ''),
  },
  {
    reason: 'XAUTOCLAIM allocates COUNT entries: the reply depends on memory',
    matches: (name, args) => {
      if (name !== 'XAUTOCLAIM') return false
      const count = Number(after(args, 'COUNT'))
      return count > 1e6 && count < 2 ** 59
    },
  },
  {
    reason: 'the members or keys of a partial scan depend on the hash seed',
    matches: (name, args) =>
      (name === 'SCAN' || name === 'SSCAN') &&
      Number(after(args, 'COUNT') ?? 10) > 0 &&
      Number(after(args, 'COUNT') ?? 10) < 1000,
  },
  {
    // `SSCAN s -1` (#869): -1 is the last cursor there is, 2^64 - 1.
    reason: 'before 7.4 a scan from -1 visits one bucket of the hash table',
    matches: (name, args, profile) =>
      !profile.has('scan.cursor-string2ull') &&
      ((name === 'SCAN' && args[1] === '-1') ||
        (name === 'SSCAN' && args[2] === '-1')),
  },
  {
    // Without ALPHA, equal weights fall back to comparing the elements.
    reason: 'SORT leaves equal weights, and BY nosort all, in hash order',
    matches: (name, args) => {
      if (name !== 'SORT' && name !== 'SORT_RO') return false
      const by = after(args, 'BY')
      if (by === undefined) return false
      return (
        !by.includes('*') || args.some(arg => arg.toUpperCase() === 'ALPHA')
      )
    },
  },
  {
    // redis@6.2.14 timeout.c:172 cuts the milliseconds off, 7.0 rounds up.
    reason: 'Redis 6.2 takes a timeout of 0.001 for 0 and blocks for good',
    matches: (name, args, { flavor, version }) => {
      const timeout = Number(args.at(-1))
      return (
        flavor === 'redis' &&
        version.startsWith('6.2.') &&
        /^B([LR]POP|LMOVE|RPOPLPUSH|ZPOPM(IN|AX))$/.test(name) &&
        timeout > 0 &&
        timeout <= 0.001
      )
    },
  },
  {
    reason: 'the time becomes part of the data',
    matches: (name, args) => name === 'XADD' && args.includes('*'),
  },
]

function isScript(name: string): boolean {
  return name === 'EVAL' || name === 'EVAL_RO'
}

/** The entry that excludes `args`, if any. */
export function exclusionFor(
  args: readonly string[],
  profile: CompatibilityProfile,
): Exclusion | undefined {
  const name = args[0]?.toUpperCase() ?? ''
  // A script that runs the command it is given: `EVAL <script> 0 <command...>`.
  if (isScript(name) && args.length > 3) {
    const inner = exclusionFor(args.slice(3), profile)
    if (inner) return inner
  }
  return EXCLUSIONS.find(({ matches }) => matches(name, args, profile))
}

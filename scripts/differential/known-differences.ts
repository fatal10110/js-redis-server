import type { CompatibilityProfile } from '../../src/core/compatibility'
import { commandName } from './masks'

export type Difference = {
  testCase: string
  resp: 2 | 3
  /** The index of the step; the number of steps for the state afterwards. */
  step: number
  /** The command, or `(rest)` and the connection it was left on. */
  args: readonly string[]
  /**
   * The commands the step ran: the one a script runs, those of a transaction
   * for the events of its EXEC.
   */
  commands: ReadonlyArray<readonly string[]>
  /** Whether the keyspace events differ, not the reply. */
  events: boolean
  /** What the real server replied to the whole step, noise included. */
  reply: string
  /** The replies, rendered and without their noise. */
  real: string
  mock: string
}

/**
 * A difference an open issue tracks. The run stays green on it, and fails once
 * no case shows it on a profile it names: remove the entry with the fix.
 */
export type KnownDifference = {
  issue: number
  what: string
  /** Every profile when left out. */
  profiles?: readonly string[]
  /**
   * Whether it leaves both servers in one state, so that the case can go on.
   * When left out, two errors do, and so do events, but for those of a key
   * only one of them expired.
   */
  sameState?: boolean
  matches(difference: Difference): boolean
}

const runs = ({ commands }: Difference, pattern: RegExp) =>
  commands.some(args => pattern.test(commandName(args)))

const isError = (reply: string) => /^-[A-Z]+ /.test(reply)

/** Two errors, `real` and `mock` as given. */
function errors(
  { events, real, mock }: Difference,
  realError: RegExp,
  mockError: RegExp,
): boolean {
  return (
    !events &&
    isError(real) &&
    isError(mock) &&
    realError.test(real) &&
    mockError.test(mock)
  )
}

function withoutKeymiss(events: string): string {
  return events
    .replaceAll(/\*4\[[^\]]*:keymiss" \$"(?:[^"\\]|\\.)*"\] ?/g, '')
    .trimEnd()
}

/**
 * The events without those of a lookup, when the step refused a command:
 * `keymiss`, and `expired` for a key whose time is over.
 */
function besidesKeymiss({ reply }: Difference, events: string): string {
  return /(^|[[ ])-[A-Z]+ /.test(reply)
    ? withoutKeymiss(events.replaceAll(':expired"', ':keymiss"'))
    : events
}

/** SCAN and its family, with a cursor Redis takes for a number before 7.4. */
const hasLenientCursor = ({ commands }: Difference) =>
  commands.some(
    args =>
      ['', '-1'].includes(args[/^scan$/i.test(args[0]) ? 1 : 2]) &&
      /^[hsz]?scan$/i.test(args[0]),
  )

const FIELD_COUNT = /numfields|numFields|Number of fields|FIELDS is missing/

export const KNOWN_DIFFERENCES: readonly KnownDifference[] = [
  {
    issue: 860,
    what: 'keymiss of a command that refuses an argument',
    matches: it =>
      it.events && besidesKeymiss(it, it.real) === besidesKeymiss(it, it.mock),
  },
  {
    issue: 808,
    what: 'hexpired of a hash field given a past time',
    profiles: ['valkey-9.0'],
    matches: it =>
      it.events &&
      runs(it, /^(HP?EXPIRE(AT)?|HGETEX|HSETEX)$/) &&
      besidesKeymiss(it, it.real).replaceAll(':hexpired"', ':hdel"') ===
        besidesKeymiss(it, it.mock),
  },
  {
    issue: 808,
    what: 'HSETEX with a past time publishes no hset, and keeps an empty key',
    profiles: ['valkey-9.0'],
    sameState: false,
    matches: it =>
      it.events && runs(it, /^HSETEX$/) && it.mock.includes(':hdel"'),
  },
  {
    issue: 813,
    what: 'XGROUP DELCONSUMER of a missing consumer publishes its event',
    profiles: ['redis-6.2'],
    matches: it =>
      it.events &&
      runs(it, /^XGROUP DELCONSUMER$/) &&
      it.real.includes(':xgroup-delconsumer"'),
  },
  {
    issue: 813,
    what: 'SET XX GET of a missing key publishes no keymiss',
    profiles: ['redis-6.2'],
    matches: it =>
      it.events &&
      it.commands.some(
        args => /^set$/i.test(args[0]) && args.some(arg => /^xx$/i.test(arg)),
      ) &&
      withoutKeymiss(it.real) === withoutKeymiss(it.mock),
  },
  {
    issue: 540,
    what: 'error() with a table in a script',
    profiles: ['redis-6.2'],
    sameState: true,
    matches: ({ real }) => real.includes('@err_handler_def:'),
  },
  {
    issue: 868,
    what: 'BLMPOP / BZMPOP check the timeout last',
    profiles: [
      ...['redis-7.0', 'redis-7.2', 'redis-7.4', 'redis-8.0'],
      ...['valkey-8.0', 'valkey-9.0'],
    ],
    matches: it =>
      runs(it, /^B[LZ]MPOP$/) &&
      errors(it, /numkeys|count|syntax/, /^-ERR timeout is /),
  },
  {
    issue: 868,
    what: 'LMPOP / ZMPOP check COUNT before the options after it',
    profiles: [
      ...['redis-7.0', 'redis-7.2', 'redis-7.4', 'redis-8.0'],
      ...['valkey-8.0', 'valkey-9.0'],
    ],
    matches: it =>
      runs(it, /^B?[LZ]MPOP$/) &&
      errors(it, /count should be greater than 0/, /syntax error/),
  },
  {
    issue: 868,
    what: 'LPOS COUNT and MAXLEN that are no integer',
    matches: it =>
      runs(it, /^LPOS$/) &&
      errors(it, /can't be negative$/, /value is not an integer/),
  },
  {
    issue: 868,
    what: 'too many arguments for GEODIST',
    matches: it =>
      runs(it, /^GEODIST$/) &&
      errors(it, /syntax error/, /wrong number of arguments/),
  },
  {
    issue: 868,
    what: 'COPY checks DB before the options after it',
    matches: it =>
      runs(it, /^COPY$/) &&
      errors(it, /DB index is out of range/, /syntax error/),
  },
  {
    issue: 868,
    what: 'too many arguments for LPOP / RPOP',
    matches: it =>
      runs(it, /^[LR]POP$/) &&
      errors(it, /wrong number of arguments/, /out of range/),
  },
  {
    issue: 868,
    what: 'the HEXPIRE family checks the time before the fields',
    profiles: ['redis-7.4', 'redis-8.0'],
    matches: it =>
      runs(it, /^HP?EXPIRE(AT)?$/) &&
      errors(it, /invalid expire time/, FIELD_COUNT),
  },
  {
    issue: 868,
    what: 'HGETDEL checks the type before the fields',
    profiles: ['redis-8.0'],
    matches: it =>
      runs(it, /^HGETDEL$/) && errors(it, /^-WRONGTYPE/, FIELD_COUNT),
  },
  {
    issue: 868,
    what: 'EXPIRE and the like check for unknown options first',
    profiles: [
      ...['redis-7.0', 'redis-7.2', 'redis-7.4', 'redis-8.0'],
      ...['valkey-8.0', 'valkey-9.0'],
    ],
    matches: it =>
      runs(it, /^P?EXPIRE(AT)?$/) &&
      errors(it, /Unsupported option/, /options at the same time/),
  },
  {
    issue: 868,
    what: 'HSETEX checks a time before the options after it',
    profiles: ['redis-8.0'],
    matches: it =>
      runs(it, /^HSETEX$/) &&
      errors(it, /invalid expire time/, /Only one of EX/),
  },
  {
    issue: 869,
    what: 'an empty or negative cursor',
    profiles: ['redis-6.2', 'redis-7.0', 'redis-7.2'],
    sameState: true,
    matches: it =>
      hasLenientCursor(it) &&
      (it.events
        ? withoutKeymiss(it.real) === withoutKeymiss(it.mock)
        : it.mock === '-ERR invalid cursor'),
  },
  {
    issue: 870,
    what: 'WITHSCORE of a missing member',
    profiles: [
      ...['redis-7.2', 'redis-7.4', 'redis-8.0'],
      ...['valkey-8.0', 'valkey-9.0'],
    ],
    sameState: true,
    matches: it =>
      runs(it, /^Z(REV)?RANK$/) && it.real === '*-1' && it.mock === '$-1',
  },
  {
    issue: 871,
    what: 'SET IFEQ',
    profiles: ['valkey-9.0'],
    matches: it =>
      runs(it, /^SET$/) &&
      it.args.some(arg => /^ifeq$/i.test(arg)) &&
      it.mock === '-ERR syntax error',
  },
  {
    issue: 872,
    what: 'DECRBY by the lowest integer',
    profiles: ['redis-6.2'],
    matches: it =>
      runs(it, /^DECRBY$/) && it.mock === '-ERR decrement would overflow',
  },
]

/** Whether a case can go on after `difference`, which `known` explains. */
export function leavesSameState(
  known: KnownDifference,
  { events, real, mock }: Difference,
): boolean {
  if (known.sameState !== undefined) return known.sameState
  if (events) return !(real + mock).includes(':expired"')
  return isError(real) && isError(mock)
}

export function profileName({ flavor, version }: CompatibilityProfile): string {
  return `${flavor}-${version.split('.').slice(0, 2).join('.')}`
}

export function knownFor(profile: CompatibilityProfile): KnownDifference[] {
  const name = profileName(profile)
  return KNOWN_DIFFERENCES.filter(
    ({ profiles }) => !profiles || profiles.includes(name),
  )
}

export function knownDifference(
  profile: CompatibilityProfile,
  difference: Difference,
): KnownDifference | undefined {
  return knownFor(profile).find(({ matches }) => matches(difference))
}

import type { CompatibilityProfile } from '../../src/core/compatibility'
import { eventsIn, onlyAdds, sameEvents, type KeyEvent } from './events'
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
  /** Whether it is the reply `EXEC` gives to `args`. */
  queued?: boolean
  /** Whether the keyspace events differ, not the reply. */
  events: boolean
  /** What the real server replied to each of them, noise included. */
  replies: readonly string[]
  /** The replies, rendered and without their noise. */
  real: string
  mock: string
  /** The database a difference of the final keyspace is in, when not 0. */
  database?: number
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

/** The commands of the step whose real reply is one `reply` accepts. */
function commandsWith(
  { commands, replies }: Difference,
  reply: (reply: string) => boolean,
): ReadonlyArray<readonly string[]> {
  return commands.filter((_, i) => reply(replies[i]))
}

/**
 * The events of both sides without those of the lookups refused commands do:
 * `keymiss`, and `expired` for a key whose time is over.
 */
function besidesRefused(it: Difference): Record<'real' | 'mock', KeyEvent[]> {
  const refused = commandsWith(it, reply => /(^|[[ ])-[A-Z]+ /.test(reply))
  const keys = new Set(refused.flatMap(args => args.slice(1)))
  const rest = (events: string) =>
    eventsIn(events).filter(
      ({ name, key }) => !(/^(keymiss|expired)$/.test(name) && keys.has(key)),
    )
  return { real: rest(it.real), mock: rest(it.mock) }
}

/** The key of an `HSETEX` whose time is over, if it is one. */
function pastHsetex(args: readonly string[]): string[] {
  if (!/^hsetex$/i.test(args[0])) return []
  const at = args.findIndex((arg, i) => i > 1 && /^[EP]X(AT)?$/i.test(arg))
  if (at < 0) return []
  const unit = args[at].toUpperCase()
  const time = Number(args[at + 1]) * (unit.startsWith('P') ? 1 : 1000)
  return time <= (unit.endsWith('AT') ? Date.now() : 0) ? [args[1]] : []
}

/**
 * Whether the sides differ only in that the mock publishes `hset`, `hdel` (and
 * `del`) for `keys` where the real server publishes `hexpired` (and `del`), or
 * nothing.
 */
function onlyPastHset(
  real: readonly KeyEvent[],
  mock: readonly KeyEvent[],
  keys: readonly string[],
): boolean {
  let [i, j, found] = [0, 0, false]
  while (i < real.length || j < mock.length) {
    const key = mock[j]?.key
    const next = (event: KeyEvent | undefined, name: string) =>
      event?.name === name && event.key === key ? 1 : 0
    if (
      keys.includes(key) &&
      next(mock[j], 'hset') &&
      next(mock[j + 1], 'hdel')
    ) {
      j += 2
      j += next(mock[j], 'del')
      if (next(real[i], 'hexpired')) {
        i++
        i += next(real[i], 'del')
      }
      found = true
    } else if (real[i]?.frame === mock[j]?.frame) {
      i++
      j++
    } else {
      return false
    }
  }
  return found
}

/** SCAN and its family, with a cursor Redis takes for a number before 7.4. */
const lenientScans = ({ commands }: Difference) =>
  commands.filter(
    args =>
      ['', '-1'].includes(args[/^scan$/i.test(args[0]) ? 1 : 2]) &&
      /^[hsz]?scan$/i.test(args[0]),
  )

const FIELD_COUNT = /numfields|numFields|Number of fields|FIELDS is missing/

export const KNOWN_DIFFERENCES: readonly KnownDifference[] = [
  {
    issue: 860,
    what: 'keymiss of a command that refuses an argument',
    matches: it => {
      const { real, mock } = besidesRefused(it)
      return it.events && sameEvents(real, mock)
    },
  },
  {
    issue: 808,
    what: 'hexpired of a hash field given a past time',
    profiles: ['valkey-9.0'],
    matches: it => {
      const { real, mock } = besidesRefused(it)
      const asHdel = real.map(event => ({
        ...event,
        frame: event.frame.replace(':hexpired" $', ':hdel" $'),
      }))
      return (
        it.events &&
        runs(it, /^(HP?EXPIRE(AT)?|HGETEX|HSETEX)$/) &&
        sameEvents(asHdel, mock)
      )
    },
  },
  {
    issue: 808,
    what: 'HSETEX with a past time publishes no hset, and keeps an empty key',
    profiles: ['valkey-9.0'],
    sameState: false,
    matches: it => {
      const { real, mock } = besidesRefused(it)
      return (
        it.events && onlyPastHset(real, mock, it.commands.flatMap(pastHsetex))
      )
    },
  },
  {
    issue: 813,
    what: 'XGROUP DELCONSUMER of a missing consumer publishes its event',
    profiles: ['redis-6.2'],
    matches: it => {
      const { real, mock } = besidesRefused(it)
      // A missing consumer has no pending entries to count.
      const keys = commandsWith(it, reply => reply === ':0')
        .filter(args => commandName(args) === 'XGROUP DELCONSUMER')
        .map(args => args[2])
      return it.events && onlyAdds(real, mock, 'xgroup-delconsumer', keys)
    },
  },
  {
    issue: 813,
    what: 'SET XX GET of a missing key publishes no keymiss',
    profiles: ['redis-6.2'],
    matches: it => {
      const { real, mock } = besidesRefused(it)
      const has = (args: readonly string[], option: string) =>
        args.slice(3).some(arg => arg.toUpperCase() === option)
      const keys = commandsWith(it, reply => /^(\$-1|_)$/.test(reply))
        .filter(args => commandName(args) === 'SET')
        .filter(args => has(args, 'XX') && has(args, 'GET'))
        .map(args => args[1])
      return it.events && onlyAdds(mock, real, 'keymiss', keys)
    },
  },
  {
    issue: 875,
    what: 'OBJECT REFCOUNT of a value set in the same transaction',
    sameState: true,
    matches: it =>
      it.queued === true &&
      runs(it, /^OBJECT REFCOUNT$/) &&
      it.real === ':2' &&
      it.mock === ':1',
  },
  {
    issue: 540,
    what: 'error() with a table in a script',
    profiles: ['redis-6.2'],
    sameState: true,
    matches: ({ real, mock }) =>
      isError(real) &&
      real.includes('@err_handler_def:') &&
      isError(mock) &&
      mock.includes('@user_script:'),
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
    matches: it => {
      const scans = lenientScans(it)
      if (!it.events) {
        return scans.length > 0 && it.mock === '-ERR invalid cursor'
      }
      const { real, mock } = besidesRefused(it)
      const keys = scans.map(args => args[1])
      return onlyAdds(real, mock, 'keymiss', keys)
    },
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
      runs(it, /^DECRBY$/) &&
      it.args.at(-1) === '-9223372036854775808' &&
      it.mock === '-ERR decrement would overflow',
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

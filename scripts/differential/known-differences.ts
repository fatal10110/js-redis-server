import type { CompatibilityProfile } from '../../src/core/compatibility'
import { eventsIn, sameEvents, type KeyEvent } from './events'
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

export const KNOWN_DIFFERENCES: readonly KnownDifference[] = [
  {
    issue: 808,
    what: 'hexpired of a hash field given a past time',
    profiles: ['valkey-9.0'],
    matches: it => {
      const [real, mock] = [eventsIn(it.real), eventsIn(it.mock)]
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
      const [real, mock] = [eventsIn(it.real), eventsIn(it.mock)]
      return (
        it.events && onlyPastHset(real, mock, it.commands.flatMap(pastHsetex))
      )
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
    issue: 871,
    what: 'SET IFEQ',
    profiles: ['valkey-9.0'],
    matches: it =>
      runs(it, /^SET$/) &&
      it.args.some(arg => /^ifeq$/i.test(arg)) &&
      it.mock === '-ERR syntax error',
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

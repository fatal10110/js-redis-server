import { asciiLowerCase } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import type { CompatibilityProfile } from '../core/compatibility'
import { RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import { asCString } from '../core/subcommand-errors'
import { latencyHelpLines } from './container-help'
import {
  array,
  helpReply,
  integer,
  subcommandArityError,
  unknownSubcommandError,
  verbatimText,
} from './helpers'
import { commandSubcommandInfo } from './introspection'

type Subcommand = {
  /** The arguments after its name; any number without it. */
  argCount?: number
  run: (args: readonly Buffer[], profile: CompatibilityProfile) => RedisResult
}

const SUBCOMMANDS = new Map<string, Subcommand>([
  ['latest', { argCount: 0, run: () => array([]) }],
  ['history', { argCount: 1, run: () => array([]) }],
  ['reset', { run: () => integer(0) }],
  [
    'graph',
    {
      argCount: 1,
      run: ([event]) => {
        throw new RedisCommandError(
          Buffer.concat([
            Buffer.from("No samples available for event '"),
            asCString(event),
            Buffer.from("'"),
          ]),
        )
      },
    },
  ],
  [
    'doctor',
    { argCount: 0, run: (_, profile) => verbatimText(doctorReport(profile)) },
  ],
  ['histogram', { run: () => RedisResult.create(RedisValue.map([])) }],
  [
    'help',
    {
      argCount: 0,
      run: (_, profile) => helpReply(latencyHelpLines(profile), profile),
    },
  ],
])

/** `createLatencyReport()` with `latency-monitor-threshold` 0, the default. */
function doctorReport(profile: CompatibilityProfile): string {
  const valkey = profile.has('latency.doctor-valkey-text')
  const url = profile.has('latency.doctor-redis8-url')
    ? 'https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency-monitor'
    : 'https://redis.io/topics/latency-monitor'
  return (
    "I'm sorry, Dave, I can't do that. Latency monitoring is disabled in this " +
    `${valkey ? 'Valkey' : 'Redis'} instance. You may use "CONFIG SET latency-monitor-threshold <milliseconds>." in order to enable it.` +
    (valkey
      ? ''
      : ` If we weren't in a deep space mission I'd suggest to take a look at ${url}.`) +
    '\n'
  )
}

/**
 * LATENCY LATEST | HISTORY | RESET | GRAPH | DOCTOR | HISTOGRAM | HELP (#337),
 * as a server that has taken no samples answers: nothing is timed here.
 */
export const latencyCommand = defineCommand({
  name: 'latency',
  schema: t.object({
    subcommand: t.bulk(),
    args: t.variadic(t.bulk()),
  }),
  flags: ['admin', 'noscript'],
  introspection: {
    subcommands: [
      commandSubcommandInfo('latency|doctor', 2),
      commandSubcommandInfo('latency|graph', 3),
      commandSubcommandInfo('latency|help', 2),
      commandSubcommandInfo('latency|histogram', -2),
      commandSubcommandInfo('latency|history', 3),
      commandSubcommandInfo('latency|latest', 2),
      commandSubcommandInfo('latency|reset', -2),
    ],
  },
  keys: () => [],
  execute: ({ subcommand, args }, ctx) => {
    const { profile } = ctx.server
    const name = asciiLowerCase(subcommand.toString('latin1'))
    const known = SUBCOMMANDS.get(name)
    if (!known || (name === 'histogram' && !profile.has('latency.histogram'))) {
      throw unknownSubcommandError('LATENCY', subcommand, profile)
    }
    if (known.argCount !== undefined && args.length !== known.argCount) {
      throw subcommandArityError('LATENCY', subcommand, profile)
    }
    return known.run(args, profile)
  },
})

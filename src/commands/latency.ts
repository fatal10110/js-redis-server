import { asciiLowerCase } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import { t } from '../core/command-schema'
import { RedisCommandError } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import { asCString } from '../core/subcommand-errors'
import type { RedisServerState } from '../state/server-state'
import { latencyMonitorEnabled } from './config'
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
  run: (args: readonly Buffer[], server: RedisServerState) => RedisResult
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
    { argCount: 0, run: (_, server) => verbatimText(doctorReport(server)) },
  ],
  ['histogram', { run: histogramReply }],
  [
    'help',
    {
      argCount: 0,
      run: (_, { profile }) => helpReply(latencyHelpLines(profile), profile),
    },
  ],
])

/** `createLatencyReport()` of a server without latency events. */
function doctorReport(server: RedisServerState): string {
  const { profile } = server
  const valkey = profile.has('latency.doctor-valkey-text')
  if (latencyMonitorEnabled(server)) {
    return valkey
      ? 'No latency spike was observed during the lifetime of this Valkey instance, not in the slightest bit.\n'
      : 'Dave, no latency spike was observed during the lifetime of this Redis instance, not in the slightest bit. I honestly think you ought to sit down calmly, take a stress pill, and think things over.\n'
  }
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
 * The latencies of the commands named, or of all: those INFO latencystats is
 * made from. A container's name stands for its subcommands too, and one that
 * is unknown or has no latencies is left out (`latencySpecificCommandsFillCDF`,
 * redis@7.0.15:src/latency.c:514).
 */
function histogramReply(
  names: readonly Buffer[],
  { stats }: RedisServerState,
): RedisResult {
  const all = stats.latencyHistograms()
  const found =
    names.length === 0
      ? all
      : names.flatMap(raw => {
          const wanted = asciiLowerCase(raw.toString())
          return all.filter(
            ({ name }) => name === wanted || name.startsWith(`${wanted}|`),
          )
        })
  return RedisResult.create(
    RedisValue.map(
      found.map(({ name, calls, buckets }) => [
        RedisValue.bulkString(Buffer.from(name)),
        RedisValue.map([
          [
            RedisValue.bulkString(Buffer.from('calls')),
            RedisValue.integer(calls),
          ],
          [
            RedisValue.bulkString(Buffer.from('histogram_usec')),
            RedisValue.map(
              buckets.map(([usec, count]) => [
                RedisValue.integer(usec),
                RedisValue.integer(count),
              ]),
            ),
          ],
        ]),
      ]),
    ),
  )
}

/**
 * LATENCY LATEST | HISTORY | RESET | GRAPH | DOCTOR | HISTOGRAM | HELP (#337).
 * HISTOGRAM has the latencies of the commands run (#916). The rest answer as
 * a server without latency events: the mock monitors none.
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
    return known.run(args, ctx.server)
  },
})

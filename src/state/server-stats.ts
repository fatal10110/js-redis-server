import type { CompatibilityProfile } from '../core/compatibility'

/** The counters of one command (`struct redisCommand`), for INFO. */
export type CommandStats = {
  calls: number
  usec: number
  rejectedCalls: number
  failedCalls: number
  /** How often each latency was seen, by its {@link latencyBucket}. */
  latencies: Map<number, number>
}

/** Redis' default `latency-tracking-info-percentiles`. */
const DEFAULT_LATENCY_PERCENTILES: readonly number[] = [50, 99, 99.9]

/** `ERROR_STATS_NUMBER` (Redis) and `ERRORSTATS_LIMIT` (Valkey). */
const ERROR_CODE_LIMIT = 128

/**
 * What INFO counts since the start or the last CONFIG RESETSTAT: the live
 * fields of `# Stats` and the lines of `# Commandstats`, `# Errorstats` and
 * `# Latencystats`. `core/command-stats-accounting.ts` decides what counts.
 */
export class ServerStats {
  connectionsReceived = 0
  commandsProcessed = 0
  expiredKeys = 0
  keyspaceHits = 0
  keyspaceMisses = 0
  /** Every error reply (`stat_total_error_replies`). */
  errorReplies = 0
  /** `latency-tracking`: whether latencies are recorded and reported. */
  latencyTracking = true
  /** `latency-tracking-info-percentiles`: those `# Latencystats` has. */
  latencyPercentiles = DEFAULT_LATENCY_PERCENTILES
  /**
   * The errors `redis.call` handed to the running script, which are counted
   * already: the script's own reply passing one on does not count it again.
   */
  readonly scriptErrors = new Set<string>()
  private readonly commands = new Map<string, CommandStats>()
  private readonly errors = new Map<string, number>()
  private errorCodesFull = false
  /** `prev_err_count`: how many of {@link errorReplies} a call accounts for. */
  private accountedErrors = 0

  constructor(private readonly profile: CompatibilityProfile) {}

  command(name: string): CommandStats {
    let stats = this.commands.get(name)
    if (!stats) {
      stats = {
        calls: 0,
        usec: 0,
        rejectedCalls: 0,
        failedCalls: 0,
        latencies: new Map(),
      }
      this.commands.set(name, stats)
    }
    return stats
  }

  /**
   * Count an error reply, `text` being all of it after the `-`. Its code is
   * the first word, or `ERR` when no space follows within 32 bytes
   * (`afterErrorReply`).
   */
  countError(text: string, fromScript = false): void {
    this.errorReplies++
    const space = text.slice(0, 31).indexOf(' ')
    this.countErrorCode(space === -1 ? 'ERR' : text.slice(0, space), fromScript)
  }

  /**
   * Over the limit Redis 7.4+ drops the table and stops counting codes until
   * CONFIG RESETSTAT (`incrementErrorCount`, redis@8.0.0:src/server.c:4386);
   * Valkey 8.0+ counts further codes of scripts under one name
   * (valkey@9.0.0:src/networking.c:822).
   */
  private countErrorCode(code: string, fromScript: boolean): void {
    if (this.errorCodesFull) return
    if (this.errors.size >= ERROR_CODE_LIMIT && !this.errors.has(code)) {
      if (this.profile.has('info.errorstats-disabled-when-full')) {
        this.errors.clear()
        this.errors.set('ERRORSTATS_DISABLED', 1)
        this.errorCodesFull = true
        return
      }
      if (fromScript && this.profile.has('info.errorstats-overflow')) {
        code = 'ERRORSTATS_OVERFLOW'
      }
    }
    this.errors.set(code, (this.errors.get(code) ?? 0) + 1)
  }

  /**
   * Whether an error was counted since the last call of this, so that nested
   * calls charge it to the innermost command only (`incrCommandStatsOnError`).
   */
  takeNewErrors(): boolean {
    const isNew = this.errorReplies > this.accountedErrors
    this.accountedErrors = this.errorReplies
    return isNew
  }

  /** CONFIG RESETSTAT (`resetServerStats` and the two table resets). */
  reset(): void {
    this.connectionsReceived = 0
    this.commandsProcessed = 0
    this.expiredKeys = 0
    this.keyspaceHits = 0
    this.keyspaceMisses = 0
    this.errorReplies = 0
    this.commands.clear()
    this.errors.clear()
    this.errorCodesFull = false
  }

  /** Puts the two latency parameters back to their defaults. */
  resetSettings(): void {
    this.latencyTracking = true
    this.latencyPercentiles = DEFAULT_LATENCY_PERCENTILES
  }

  commandLines(): string[] {
    return [...this.commands]
      .filter(([, { calls, rejectedCalls, failedCalls }]) =>
        Boolean(calls || rejectedCalls || failedCalls),
      )
      .map(([name, { calls, usec, rejectedCalls, failedCalls }]) => {
        const perCall = calls === 0 ? 0 : usec / calls
        return `cmdstat_${infoSafe(name)}:calls=${calls},usec=${usec},usec_per_call=${perCall.toFixed(2)},rejected_calls=${rejectedCalls},failed_calls=${failedCalls}`
      })
  }

  /** In the order of the codes' bytes, that of Redis' radix tree. */
  errorLines(): string[] {
    return [...this.errors]
      .sort(([a], [b]) => Buffer.compare(Buffer.from(a), Buffer.from(b)))
      .map(([code, count]) => `errorstat_${infoSafe(code)}:count=${count}`)
  }

  /** Each command's line, which without percentiles ends at its colon. */
  latencyLines(): string[] {
    if (!this.latencyTracking) return []
    return [...this.commands]
      .filter(([, { latencies }]) => latencies.size > 0)
      .map(([name, { latencies }]) => {
        const percentiles = this.latencyPercentiles.map(
          p =>
            `p${formatPercentile(p)}=${(percentile(latencies, p) / 1000).toFixed(3)}`,
        )
        return `latency_percentiles_usec_${infoSafe(name)}:${percentiles.join(',')}`
      })
  }
}

/** `getSafeInfoString`: a name cannot break INFO's `name:value` lines. */
function infoSafe(name: string): string {
  return name.replace(/[#:\n\r]/g, '_')
}

/**
 * A percentile as INFO and CONFIG GET print it: C's `%f` without trailing
 * zeros (`trimDoubleString`). `toFixed` rounds the exact value as C does, but
 * a tie up and not to even, and drops the sign of `-0`. Only odd multiples of
 * 1/128 are ties at the sixth decimal.
 */
export function formatPercentile(value: number): string {
  let fixed = value.toFixed(6)
  const last = Number(fixed.at(-1))
  if ((value * 128) % 2 === 1 && last % 2 === 1) {
    fixed = `${fixed.slice(0, -1)}${last - 1}`
  }
  const sign = Object.is(value, -0) ? '-' : ''
  return sign + fixed.replace(/\.?0+$/, '')
}

/** The width of the histogram's bucket for a latency (`hdr_init(1, 1e9, 2)`). */
function bucketWidth(nanos: number): number {
  return 2 ** Math.max(Math.floor(Math.log2(nanos)) - 7, 0)
}

/**
 * The nanoseconds a latency is reported as: the highest value of its bucket
 * in Redis' latency histogram, which keeps two significant digits (1 us is
 * `1.003`).
 */
export function latencyBucket(usec: number): number {
  const nanos = Math.min(Math.max(usec * 1000, 1), 1_000_000_000)
  const width = bucketWidth(nanos)
  return (Math.floor(nanos / width) + 1) * width - 1
}

/**
 * `hdr_value_at_percentile`: the highest value of the bucket, and for
 * percentile 0 its lowest.
 */
function percentile(
  latencies: ReadonlyMap<number, number>,
  wanted: number,
): number {
  const sorted = [...latencies].sort(([a], [b]) => a - b)
  const total = sorted.reduce((sum, [, count]) => sum + count, 0)
  const rank = Math.max(Math.floor((wanted / 100) * total + 0.5), 1)
  let seen = 0
  for (const [nanos, count] of sorted) {
    seen += count
    if (seen >= rank) {
      return wanted === 0 ? nanos + 1 - bucketWidth(nanos) : nanos
    }
  }
  return 0
}

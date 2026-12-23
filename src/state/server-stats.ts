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
const LATENCY_PERCENTILES = [50, 99, 99.9]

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

  latencyLines(): string[] {
    return [...this.commands]
      .filter(([, { latencies }]) => latencies.size > 0)
      .map(([name, { latencies }]) => {
        const percentiles = LATENCY_PERCENTILES.map(
          p => `p${p}=${(percentile(latencies, p) / 1000).toFixed(3)}`,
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
 * The nanoseconds a latency is reported as: the highest value of its bucket
 * in Redis' latency histogram, which keeps two significant digits (1 us is
 * `1.003`; `hdr_init(1, 1000000000, 2)`).
 */
export function latencyBucket(usec: number): number {
  const nanos = Math.min(Math.max(usec * 1000, 1), 1_000_000_000)
  const width = 2 ** Math.max(Math.floor(Math.log2(nanos)) - 7, 0)
  return (Math.floor(nanos / width) + 1) * width - 1
}

/** `hdr_value_at_percentile`. */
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
    if (seen >= rank) return nanos
  }
  return 0
}

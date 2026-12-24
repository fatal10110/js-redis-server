/* eslint-disable no-restricted-properties -- the one reader of the real clock */

/** The latest time a JavaScript `Date` holds. */
const MAX_TIME_MS = 8.64e15

/**
 * The time a server goes by: `Date.now()`, read anew each time, plus an offset
 * that only {@link advance} and {@link setTime} change. Moving it is a step of
 * the system clock to the server: time goes on from there, deadlines keep
 * their absolute time, and waits listen to {@link onMove} to end or to set
 * their timers again.
 *
 * What takes real time does not follow it: DEBUG SLEEP, MIGRATE's sockets and
 * the delay of a cluster's replicas.
 */
export class ServerClock {
  private offsetMs = 0
  private waitOffsetMs = 0
  private readonly listeners = new Set<() => void>()
  private readonly sweeps = new Set<() => Promise<void>>()

  /** Unix time in milliseconds. */
  now(): number {
    return Date.now() + this.offsetMs
  }

  /**
   * The time blocked commands count their timeout on, from an arbitrary origin.
   * It moves with {@link advance} and {@link setTime} but not with
   * {@link reset}, which leaves a wait the time it had left.
   */
  waitTime(): number {
    return Date.now() + this.waitOffsetMs
  }

  /** Unix time in microseconds; see {@link monitorTimestampMicros}. */
  nowMicros(): number {
    return monitorTimestampMicros() + this.offsetMs * 1000
  }

  /** Move `ms` milliseconds ahead. */
  advance(ms: number): void {
    if (!Number.isInteger(ms) || ms < 0) {
      throw new Error(`Invalid time to advance ${ms}`)
    }
    this.setTime(this.now() + ms)
  }

  /** Move to a Unix time in milliseconds, or a `Date`; back works too. */
  setTime(time: number | Date): void {
    const ms = Number(time)
    if (!Number.isInteger(ms) || ms < 0 || ms > MAX_TIME_MS) {
      throw new Error(`Invalid time ${ms}`)
    }
    const offsetMs = ms - Date.now()
    this.waitOffsetMs += offsetMs - this.offsetMs
    this.move(offsetMs)
  }

  /** Back to the real time; {@link waitTime} goes on as it was. */
  reset(): void {
    this.move(0)
  }

  /** Call `listener` after each move, until the returned function is called. */
  onMove(listener: () => void): () => void {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  /**
   * Have {@link sweep} call `sweep`, until the returned function is called: how
   * each open server lets go of what expired by this clock.
   */
  onSweep(sweep: () => Promise<void>): () => void {
    this.sweeps.add(sweep)
    return () => {
      this.sweeps.delete(sweep)
    }
  }

  /** Expire what is due on every open server that goes by this clock. */
  async sweep(): Promise<void> {
    await Promise.all([...this.sweeps].map(sweep => sweep()))
  }

  private move(offsetMs: number): void {
    if (offsetMs === this.offsetMs) return
    this.offsetMs = offsetMs
    for (const listener of this.listeners) listener()
  }
}

/**
 * Wall-clock source for `MONITOR` line timestamps.
 *
 * Real Redis stamps each line from `gettimeofday()`, so the six fractional
 * digits it prints carry genuine microsecond resolution. `Date.now()` only
 * resolves to whole milliseconds — it looks the same on the wire but leaves the
 * last three digits permanently `000` (#388). `process.hrtime.bigint()` has
 * nanosecond resolution but an arbitrary origin, so the two are combined: the
 * coarse wall clock fixes the epoch, the monotonic clock supplies the
 * sub-millisecond offset from it.
 *
 * This lives in `core/` rather than `state/` because it is a clock, not state —
 * it touches no `RedisServerState`, keyspace or feed — and because
 * `command-executor.ts` is its caller. Putting it here keeps every `core/` ->
 * `state/` import type-only, as it is on `main`.
 *
 * The monotonic source is feature-detected, not assumed. The package is
 * imported by browser bundles too (the Pages demo), whose `process` polyfill
 * has no `hrtime`, and a bare `process.hrtime.bigint()` here threw while the
 * module graph was still being evaluated, before any caller code ran (#499).
 */

type MonotonicNanos = () => bigint

/**
 * The best monotonic nanosecond counter the host has: `process.hrtime.bigint()`
 * in Node, else `performance.now()` (browsers, workers, other runtimes), which
 * browsers coarsen to microseconds or worse. That is enough here: the value is
 * only an offset from a `Date.now()` anchor. `Date.now()` is the last resort,
 * which just gives the millisecond-quantized timestamps #388 fixed.
 */
function resolveMonotonicNanos(): MonotonicNanos {
  const hrtime =
    typeof process === 'object' && process !== null
      ? (process.hrtime as Partial<NodeJS.HRTime> | undefined)
      : undefined
  if (typeof hrtime?.bigint === 'function') {
    return () => process.hrtime.bigint()
  }

  const clock = typeof performance === 'object' ? performance : undefined
  if (typeof clock?.now === 'function') {
    return () => BigInt(Math.round(clock.now() * 1e6))
  }

  return () => BigInt(Date.now()) * 1_000_000n
}

/** A monotonic clock in nanoseconds, from an arbitrary origin. */
export const monotonicNanos = resolveMonotonicNanos()
let wallClockOriginMicros = BigInt(Date.now()) * 1000n
let monotonicOriginNanos = monotonicNanos()

/**
 * How far the derived clock may drift from `Date.now()` before the anchor is
 * recaptured. The monotonic clock does not follow NTP adjustments, suspend /
 * resume, or manual clock changes, so without a resync a long-lived server
 * would slowly diverge from wall-clock time. One second is far above normal
 * drift, and the wide margin keeps the common case free of the millisecond-
 * scale jitter inherent in comparing a floored `Date.now()` against a precise
 * offset.
 */
const RESYNC_THRESHOLD_MICROS = 1_000_000n

/**
 * Current time in microseconds since the Unix epoch, with genuine
 * sub-millisecond resolution.
 *
 * Monotonic **while the wall clock is stable**, which is the only case the
 * server ever sees in practice. It is deliberately *not* monotonic across a
 * wall-clock step larger than {@link RESYNC_THRESHOLD_MICROS}: the anchor is
 * recaptured and the returned value follows the new wall clock, so a backwards
 * step produces a backwards timestamp. That matches real Redis, whose
 * `gettimeofday()` does exactly the same thing — a MONITOR capture taken across
 * an NTP step is not ordered there either.
 *
 * Two known costs of the resync path, both accepted:
 *
 *  - the single line emitted at a resync is millisecond-quantized, because a
 *    freshly floored `Date.now()` is all the precision available at that
 *    instant. Resolution returns on the next call;
 *  - between resyncs the value may sit up to a second away from true
 *    wall-clock time, where real Redis is always exact.
 */
export function monitorTimestampMicros(): number {
  const wallClockMicros = BigInt(Date.now()) * 1000n
  const elapsedMicros = (monotonicNanos() - monotonicOriginNanos) / 1000n
  const derivedMicros = wallClockOriginMicros + elapsedMicros

  const drift =
    derivedMicros > wallClockMicros
      ? derivedMicros - wallClockMicros
      : wallClockMicros - derivedMicros

  if (drift <= RESYNC_THRESHOLD_MICROS) {
    return Number(derivedMicros)
  }

  wallClockOriginMicros = wallClockMicros
  monotonicOriginNanos = monotonicNanos()
  return Number(wallClockMicros)
}

/**
 * Render a microsecond epoch timestamp the way real Redis writes it on a
 * `MONITOR` line: `<unix-seconds>.<6 digits>`. Split with integer arithmetic
 * rather than `(micros / 1e6).toFixed(6)`, which can round the last digit once
 * the value exceeds a double's ~15 significant digits.
 *
 * The input is coerced to a finite integer because this is a published `/core`
 * entry point. A fractional value would otherwise produce a string with two
 * decimal points (`1695000000000000.5` -> `"1695000000.0000.5"`), and `NaN` or
 * `Infinity` would produce `"NaN.000NaN"` / `"Infinity.000NaN"` — neither is a
 * timestamp at all. {@link monitorTimestampMicros} never returns any of them.
 */
export function formatMonitorTimestamp(timestampMicros: number): string {
  const micros = Number.isFinite(timestampMicros)
    ? Math.trunc(timestampMicros)
    : 0
  const seconds = Math.floor(micros / 1_000_000)
  const microseconds = micros - seconds * 1_000_000

  return `${seconds}.${String(microseconds).padStart(6, '0')}`
}

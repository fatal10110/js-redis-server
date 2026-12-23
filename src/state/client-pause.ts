import { ServerClock } from '../core/clock'

/** What a CLIENT PAUSE holds back: may-replicate commands, or every command. */
export type ClientPauseMode = 'write' | 'all'

/** `setTimeout` takes at most a signed 32-bit delay. */
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1

/**
 * The server-wide CLIENT PAUSE state (`pauseClientsByClient` /
 * `pauseActions` in networking.c). A new pause keeps the later end time and
 * the stricter mode (a WRITE pause never downgrades an ALL one); CLIENT
 * UNPAUSE, or the end time passing, lifts it and lets every postponed command
 * run, in the order they were postponed.
 */
export class ClientPauseState {
  private endMs = 0
  private pausedMode: ClientPauseMode | null = null
  private timer: ReturnType<typeof setTimeout> | undefined
  private unpaused: { promise: Promise<void>; resolve: () => void } | undefined
  /** Postponed commands still waiting (their session not aborted). */
  private waiters = 0

  private stopFollowingClock: (() => void) | undefined

  constructor(private readonly clock = new ServerClock()) {}

  /** The active pause's mode, or `null` when nothing is paused. */
  get mode(): ClientPauseMode | null {
    if (this.pausedMode !== null && this.clock.now() >= this.endMs) {
      this.unpause()
    }
    return this.pausedMode
  }

  /**
   * Pause until the absolute time `endMs` (an end in the past, such as
   * `CLIENT PAUSE 0`'s, only takes part in the max of the end times).
   */
  pause(endMs: number, mode: ClientPauseMode): void {
    const current = this.mode
    this.pausedMode = current === 'all' ? 'all' : mode
    this.endMs = Math.max(current === null ? 0 : this.endMs, endMs)
    if (this.mode !== null) {
      this.armTimer()
    }
  }

  /** CLIENT UNPAUSE: lift the pause now. */
  unpause(): void {
    this.pausedMode = null
    this.endMs = 0
    this.stopFollowingClock?.()
    this.stopFollowingClock = undefined
    clearTimeout(this.timer)
    this.timer = undefined
    this.waiters = 0
    const unpaused = this.unpaused
    this.unpaused = undefined
    unpaused?.resolve()
  }

  /**
   * Settles once the current pause is lifted. A postponed command keeps the
   * process alive until then, like any pending reply; an idle pause does not,
   * nor does one whose waiters all gave up (`signal` aborted: the session
   * closed).
   */
  whenUnpaused(signal?: AbortSignal): Promise<void> {
    if (!this.unpaused) {
      let resolve!: () => void
      const promise = new Promise<void>(done => {
        resolve = done
      })
      this.unpaused = { promise, resolve }
    }
    const unpaused = this.unpaused
    if (signal?.aborted) {
      return unpaused.promise
    }

    this.waiters++
    this.timer?.ref?.()
    if (signal) {
      const onAbort = () => {
        if (this.unpaused === unpaused && --this.waiters === 0) {
          this.timer?.unref?.()
        }
      }
      signal.addEventListener('abort', onAbort, { once: true })
      void unpaused.promise.then(() =>
        signal.removeEventListener('abort', onAbort),
      )
    }
    return unpaused.promise
  }

  private armTimer(): void {
    this.stopFollowingClock ??= this.clock.onMove(() => {
      if (this.mode !== null) this.armTimer()
    })
    clearTimeout(this.timer)
    const delay = Math.min(
      Math.max(this.endMs - this.clock.now(), 0),
      MAX_TIMER_DELAY_MS,
    )
    this.timer = setTimeout(() => {
      this.timer = undefined
      // Reading `mode` lifts an expired pause; a longer one re-arms.
      if (this.mode !== null) {
        this.armTimer()
      }
    }, delay)
    if (this.waiters === 0) {
      this.timer.unref?.()
    }
  }
}

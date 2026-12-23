import type { ServerClock } from '../core/clock'
import type { RdbFile } from './rdb/file'

/**
 * What the persistence commands and LASTSAVE report, and the RDB file, which
 * stays in memory for DEBUG RELOAD (#119). A save is done as soon as it is asked for, so a background job is
 * only ever seen running, or waiting, by the later commands of the same EXEC,
 * where real servers cannot reap (or start) the child either.
 */
export class PersistenceState {
  /** Unix time of the last save, in seconds; the start time before any. */
  lastSave: number
  /** What the last save wrote; undefined before any. */
  rdbFile?: RdbFile
  /** The background child started earlier in the running EXEC (6.2). */
  child: 'rdb' | 'aof' | null = null
  /** What an `rdb` child writes: the dataset as it was at the fork. */
  private childFile?: RdbFile
  /** Takes the file of a BGSAVE that waits for the running EXEC to end. */
  scheduledSave: (() => RdbFile) | null = null

  constructor(private readonly clock: ServerClock) {
    this.lastSave = this.unixTimeSeconds()
  }

  /** Forget the last save, as at startup. */
  reset(): void {
    this.rdbFile = undefined
    this.lastSave = this.unixTimeSeconds()
  }

  saved(file: RdbFile): void {
    this.rdbFile = file
    this.lastSave = this.unixTimeSeconds()
  }

  forkSave(file: RdbFile): void {
    this.child = 'rdb'
    this.childFile = file
  }

  /**
   * Kill the `rdb` child, so that it writes nothing. As on a real server it
   * counts as running until it is reaped, which is after the EXEC.
   */
  killSave(): void {
    this.childFile = undefined
  }

  /** The EXEC is over: its background jobs run, and are done. */
  finishBackgroundJobs(): void {
    const file = this.childFile ?? this.scheduledSave?.()
    if (file) this.saved(file)
    this.child = null
    this.childFile = undefined
    this.scheduledSave = null
  }

  private unixTimeSeconds(): number {
    return Math.floor(this.clock.now() / 1000)
  }
}

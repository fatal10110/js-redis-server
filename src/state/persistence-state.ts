/**
 * What the persistence commands and LASTSAVE report. Nothing is written
 * anywhere: a save is done as soon as it is asked for, so a background job is
 * only ever seen running, or waiting, by the later commands of the same EXEC,
 * where real servers cannot reap (or start) the child either.
 */
export class PersistenceState {
  /** Unix time of the last save, in seconds; the start time before any. */
  lastSave = unixTimeSeconds()
  /** The background child started earlier in the running EXEC (6.2). */
  child: 'rdb' | 'aof' | null = null
  /** A BGSAVE of the running EXEC waits for it to end. */
  saveScheduled = false

  saved(): void {
    this.lastSave = unixTimeSeconds()
  }

  /** The EXEC is over: its background jobs run, and are done. */
  finishBackgroundJobs(): void {
    if (this.child === 'rdb' || this.saveScheduled) {
      this.saved()
    }
    this.child = null
    this.saveScheduled = false
  }
}

function unixTimeSeconds(): number {
  return Math.floor(Date.now() / 1000)
}

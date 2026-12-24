import { randomHexId } from './random-id'

export type SlotRange = readonly [start: number, end: number]

/**
 * A slot migration as one node logs it (`slotMigrationJob`, valkey@9.0.0
 * cluster_migrateslots.c). It is `connecting` until it runs, all at once, so
 * the other states of a real one in progress never show.
 */
export type SlotMigrationJob = {
  /** The same on both nodes. */
  readonly name: string
  readonly operation: 'EXPORT' | 'IMPORT'
  readonly ranges: readonly SlotRange[]
  /** Their node ids; not known to a replica of the target. */
  readonly nodes?: { readonly source: string; readonly target: string }
  /** Unix time in seconds, like {@link updatedAt}. */
  readonly createdAt: number
  updatedAt: number
  state: 'connecting' | SlotMigrationOutcome
  message: string
}

export type SlotMigrationOutcome = 'success' | 'cancelled' | 'failed'

/** The slot migrations of a node (`server.cluster->slot_migration_jobs`). */
export class SlotMigrations {
  /** The newest first. */
  private jobs: SlotMigrationJob[] = []

  constructor(private readonly clock: { now(): number }) {}

  start(
    ranges: readonly SlotRange[],
    source: string,
    target: string,
  ): SlotMigrationJob {
    return this.add({
      name: randomHexId(),
      operation: 'EXPORT',
      ranges,
      nodes: { source, target },
      state: 'connecting',
    })
  }

  /** Log the import of `job`'s slots; `tracking`: by a replica's master. */
  logImport(job: SlotMigrationJob, tracking: boolean): void {
    this.add({
      name: job.name,
      operation: 'IMPORT',
      ranges: job.ranges,
      ...(!tracking && { nodes: job.nodes }),
      state: 'success',
    })
  }

  finish(
    job: SlotMigrationJob,
    state: SlotMigrationOutcome,
    message = '',
  ): void {
    job.state = state
    job.message = message
    job.updatedAt = this.seconds()
  }

  /** End every job in progress; false when there is none. */
  finishAll(state: SlotMigrationOutcome, message?: string): boolean {
    const jobs = this.inProgress()
    for (const job of jobs) this.finish(job, state, message)
    return jobs.length > 0
  }

  inProgress(): SlotMigrationJob[] {
    return this.jobs.filter(job => job.state === 'connecting')
  }

  /**
   * Every job, without the oldest finished ones over `maxLength`
   * (`clusterCleanupSlotMigrationLog`, which a real node calls from its cron).
   */
  list(maxLength: number): readonly SlotMigrationJob[] {
    let excess = this.jobs.length - maxLength
    this.jobs = this.jobs
      .reverse()
      .filter(job => job.state === 'connecting' || excess-- <= 0)
      .reverse()
    return this.jobs
  }

  private add(
    job: Omit<SlotMigrationJob, 'createdAt' | 'updatedAt' | 'message'>,
  ): SlotMigrationJob {
    const now = this.seconds()
    const added = { ...job, createdAt: now, updatedAt: now, message: '' }
    this.jobs.unshift(added)
    return added
  }

  private seconds(): number {
    return Math.floor(this.clock.now() / 1000)
  }
}

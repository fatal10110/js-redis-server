import type { Unsubscribe } from './mutation-events'
import { randomHexId } from './random-id'

/**
 * A server's place in a replication stream (`master_replid`,
 * `master_repl_offset`). A master's offset grows by one for each change it
 * sends its replicas, where real Redis counts the bytes, and stays 0 without
 * replicas; a replica's is the master's offset of the last change it applied.
 */
export class ReplicationState {
  private currentId = randomHexId()
  private currentOffset = 0
  /** The history this server had before (`master_replid2`), if any. */
  previous?: { readonly id: string; readonly endOffset: number }
  /** A backlog outlives the replica, or the master, it was made for. */
  keepsBacklog = false
  private readonly listeners = new Set<() => void>()

  get id(): string {
    return this.currentId
  }

  get offset(): number {
    return this.currentOffset
  }

  moveTo(offset: number): void {
    this.currentOffset = offset
    for (const listener of [...this.listeners]) listener()
  }

  /**
   * Whether a replica can go on from `master` without a copy of its data
   * (`masterTryPartialResynchronization`): it is at the same place of the same
   * history, or of the one the master had before a failover. A real master also
   * sends what the replica missed since, from its backlog.
   */
  canResumeFrom(master: ReplicationState): boolean {
    if (this.currentOffset !== master.offset) return false
    const { id, previous } = master
    return (
      this.currentId === id ||
      (this.currentId === previous?.id &&
        this.currentOffset < previous.endOffset)
    )
  }

  /**
   * Take part in the history of `master`; with a full copy of its data
   * (`resumed` false), this server's own is forgotten.
   */
  join(master: ReplicationState, resumed: boolean): void {
    if (!resumed) {
      this.previous = undefined
    } else if (this.currentId !== master.id) {
      this.previous = {
        id: this.currentId,
        endOffset: this.currentOffset + 1,
      }
    }
    this.currentId = master.id
    this.keepsBacklog = true
    master.keepsBacklog = true
  }

  /**
   * Leave the master for a history of its own, at the offset reached
   * (`shiftReplicationId`).
   */
  startOwnHistory(): void {
    this.previous = { id: this.currentId, endOffset: this.currentOffset + 1 }
    this.currentId = randomHexId()
    this.keepsBacklog = true
  }

  /** Call `listener` each time the offset has moved. */
  onMove(listener: () => void): Unsubscribe {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }
}

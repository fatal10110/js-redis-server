import type { Unsubscribe } from './mutation-events'

/**
 * A server's place in a replication stream (`master_replid`,
 * `master_repl_offset`). A master's offset grows by one for each change it
 * sends its replicas, where real Redis counts the bytes, and stays 0 without
 * replicas; a replica's is the master's offset of the last change it applied.
 */
export class ReplicationState {
  private currentId = randomReplicationId()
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
   * Leave the master of history `masterId` for a history of its own, at the
   * offset reached (`shiftReplicationId`).
   */
  startOwnHistory(masterId: string): void {
    this.previous = { id: masterId, endOffset: this.currentOffset + 1 }
    this.currentId = randomReplicationId()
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

// The global, not `node:crypto`: the browser demo's stand-in for that module
// has nothing random.
function randomReplicationId(): string {
  return Buffer.from(
    globalThis.crypto.getRandomValues(new Uint8Array(20)),
  ).toString('hex')
}

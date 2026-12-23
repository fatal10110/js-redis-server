import type { Unsubscribe } from './mutation-events'

/**
 * A server's place in a replication stream (`master_replid`,
 * `master_repl_offset`). A master's offset grows by one for each change it
 * sends its replicas, where real Redis counts the bytes, and stays 0 without
 * replicas; a replica's is the master's offset of the last change it applied.
 */
export class ReplicationState {
  // The global, not `node:crypto`: the browser demo's stand-in for that module
  // has nothing random.
  readonly id = Buffer.from(
    globalThis.crypto.getRandomValues(new Uint8Array(20)),
  ).toString('hex')
  private currentOffset = 0
  private readonly listeners = new Set<() => void>()

  get offset(): number {
    return this.currentOffset
  }

  moveTo(offset: number): void {
    this.currentOffset = offset
    for (const listener of [...this.listeners]) listener()
  }

  /** Call `listener` each time the offset has moved. */
  onMove(listener: () => void): Unsubscribe {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }
}

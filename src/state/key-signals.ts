import type { RedisDataValue } from './data-types'
import type { OriginClient } from './database'
import type { Unsubscribe } from './mutation-events'

/**
 * Signals about single keys that are no mutation events: they never fire a
 * keyspace notification or a client-side caching invalidation, and are not
 * replicated. Mutations go through the {@link RedisMutationBus} instead.
 */
export class KeySignals<TSignal = void> {
  private readonly listeners = new Map<string, Set<(signal: TSignal) => void>>()

  subscribe(key: Buffer, listener: (signal: TSignal) => void): Unsubscribe {
    const id = key.toString('hex')
    let listeners = this.listeners.get(id)
    if (!listeners) {
      listeners = new Set()
      this.listeners.set(id, listeners)
    }

    listeners.add(listener)
    return () => {
      listeners.delete(listener)
      if (listeners.size === 0) {
        this.listeners.delete(id)
      }
    }
  }

  signal(key: Buffer, signal: TSignal): void {
    this.send(key.toString('hex'), signal)
  }

  /**
   * Signal every key listened to for which `signalOf` (given the key's hex id)
   * returns something.
   */
  signalEach(signalOf: (id: string) => TSignal | null): void {
    for (const id of Array.from(this.listeners.keys())) {
      const signal = signalOf(id)
      if (signal !== null) this.send(id, signal)
    }
  }

  private send(id: string, signal: TSignal): void {
    const listeners = this.listeners.get(id)
    if (!listeners) return
    for (const listener of Array.from(listeners)) listener(signal)
  }
}

/**
 * What SWAPDB did to a key that at least one of the two databases held. Keys
 * past their deadline but not removed yet count as held, as in real Redis.
 */
export type KeySwap = {
  /** Whether this database held the key before the swap. */
  existed: boolean
  /** The type of the value it holds now, or null without one. */
  valueType: RedisDataValue['type'] | null
  /** Whether what it holds now is past its deadline. */
  expired: boolean
  /** The client whose command it was. */
  client?: OriginClient
}

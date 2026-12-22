import crypto from 'node:crypto'
import type { Unsubscribe } from './mutation-events'

/** A change that Redis 6.2 propagates to its replicas. */
export type ScriptCacheChange =
  { type: 'load'; script: Buffer } | { type: 'flush' }

export class RedisScriptCache {
  private readonly scripts = new Map<string, Buffer>()
  private readonly listeners = new Set<(change: ScriptCacheChange) => void>()

  /** Cache a script EVAL ran: known to this node only. */
  load(script: Buffer): string {
    const sha = crypto.createHash('sha1').update(script).digest('hex')
    this.scripts.set(sha, Buffer.from(script))
    return sha
  }

  /** SCRIPT LOAD: {@link load}, told to the subscribers. */
  loadAndPropagate(script: Buffer): string {
    const sha = this.load(script)
    this.emit({ type: 'load', script: Buffer.from(script) })
    return sha
  }

  list(): Buffer[] {
    return Array.from(this.scripts.values(), script => Buffer.from(script))
  }

  /** Hear of every {@link loadAndPropagate} and {@link flush}. */
  subscribe(listener: (change: ScriptCacheChange) => void): Unsubscribe {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  get(sha: string): Buffer | null {
    const script = this.scripts.get(normalizeSha(sha))
    return script ? Buffer.from(script) : null
  }

  exists(sha: string): boolean {
    return this.scripts.has(normalizeSha(sha))
  }

  existsAll(shas: readonly string[]): boolean[] {
    return shas.map(sha => this.exists(sha))
  }

  flush(): void {
    this.scripts.clear()
    this.emit({ type: 'flush' })
  }

  size(): number {
    return this.scripts.size
  }

  private emit(change: ScriptCacheChange): void {
    for (const listener of Array.from(this.listeners)) {
      listener(change)
    }
  }
}

function normalizeSha(sha: string): string {
  return sha.toLowerCase()
}

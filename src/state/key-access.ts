// When and how often a key was used: what a real server keeps in an object's
// `lru` field and OBJECT IDLETIME / FREQ report (#117). The field holds either
// the last access or an access counter, as `maxmemory-policy` says; the mock
// keeps both, so a policy changed at runtime finds the one it needs, where
// real Redis reads the other's bits until the key is used again.

import type { RandomSource } from '../core/random-source'

export type KeyAccess = {
  /** The last access, in Unix milliseconds. */
  readonly at: number
  /** The logarithmic access counter as of `at`. */
  readonly frequency: number
}

const LFU_INIT_VAL = 5
const LFU_MAX = 255
// The defaults of `lfu-log-factor` and `lfu-decay-time` (minutes).
const LFU_LOG_FACTOR = 10
const LFU_DECAY_MINUTES = 1

/** The access data of a key just added (`initObjectLRUOrLFU()`). */
export function newKeyAccess(now: number): KeyAccess {
  return { at: now, frequency: LFU_INIT_VAL }
}

/**
 * The access data after a lookup. `counted`: the counter goes up too
 * (`updateLFU()`): always from its initial value, then ever less likely.
 */
export function accessed(
  access: KeyAccess,
  counted: boolean,
  now: number,
  random: RandomSource,
): KeyAccess {
  const frequency = accessFrequency(access, now)
  if (!counted || frequency >= LFU_MAX) return { at: now, frequency }

  const base = Math.max(0, frequency - LFU_INIT_VAL)
  const rises = random.next() < 1 / (base * LFU_LOG_FACTOR + 1)
  return { at: now, frequency: rises ? frequency + 1 : frequency }
}

/** Whole seconds since the last access, on a clock of whole seconds. */
export function idleSeconds(access: KeyAccess, now: number): number {
  const idle = Math.floor(now / 1000) - Math.floor(access.at / 1000)
  return Math.max(0, idle)
}

/** The counter, one lower for every minute since (`LFUDecrAndReturn()`). */
export function accessFrequency(access: KeyAccess, now: number): number {
  const minutes = Math.floor(now / 60_000) - Math.floor(access.at / 60_000)
  const periods = Math.max(0, Math.floor(minutes / LFU_DECAY_MINUTES))
  return Math.max(0, access.frequency - periods)
}

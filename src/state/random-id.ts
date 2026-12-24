import type { RandomSource } from '../core/random-source'

/**
 * 40 random hex digits (`getRandomHexChars`): a node id, a replication id, a
 * shard id. Drawn from `source` when one is given, so that a seeded one repeats
 * them. Else from the global, not `node:crypto`: the browser demo's stand-in
 * for that module covers only what it has to.
 */
export function randomHexId(source?: RandomSource): string {
  const bytes = source
    ? Uint8Array.from({ length: 20 }, () => source.index(256))
    : globalThis.crypto.getRandomValues(new Uint8Array(20))
  return Buffer.from(bytes).toString('hex')
}

/**
 * 40 random hex digits (`getRandomHexChars`): a replication id, a shard id.
 * From the global, not `node:crypto`: the browser demo's stand-in for that
 * module covers only what it has to.
 */
export function randomHexId(): string {
  return Buffer.from(
    globalThis.crypto.getRandomValues(new Uint8Array(20)),
  ).toString('hex')
}

// Browser stand-in for `node:crypto`, aliased in vite.config.ts. The library
// source the demo bundles uses `randomBytes` (ACL GENPASS, src/commands/acl.ts),
// which is Web Crypto's getRandomValues here, and synchronous `createHash`:
// 'sha1' for Lua script SHA1s (src/state/script-cache.ts, src/commands/scripts.ts)
// and 'sha256' for ACL passwords (src/state/acl-users.ts). The hash callers are
// synchronous, so SubtleCrypto (async-only) cannot replace it, and the full
// `crypto-browserify` polyfill drags `elliptic` and friends into the Pages
// bundle for no reason (#393). These are small pure-JS hashes instead.

// `Buffer` here is the global, not an `import from 'buffer'`: in the bundle
// that is the same polyfill vite-plugin-node-polyfills injects into ../../src,
// so the digest has its BigInt readers (the `buffer@5` a bare 'buffer' import
// can resolve to does not).

type Input = string | Uint8Array

interface Hash {
  update(data: Input): Hash
  digest(): Buffer
  digest(encoding: 'hex'): string
}

export function createHash(algorithm: string): Hash {
  const compute = HASHES.get(algorithm.toLowerCase())
  if (!compute) {
    throw new Error(`browser demo crypto shim: unsupported hash ${algorithm}`)
  }
  const chunks: Uint8Array[] = []
  const hash: Hash = {
    update(data: Input) {
      // Same default as Node: strings hash as their UTF-8 bytes.
      chunks.push(typeof data === 'string' ? Buffer.from(data, 'utf8') : data)
      return hash
    },
    digest(encoding?: 'hex') {
      const out = Buffer.from(compute(Buffer.concat(chunks)))
      return (encoding === 'hex' ? out.toString('hex') : out) as never
    },
  }
  return hash
}

/** `size` random bytes; getRandomValues gives at most 65536 at a time. */
export function randomBytes(size: number): Buffer {
  return Buffer.from(globalThis.crypto.getRandomValues(new Uint8Array(size)))
}

export default { createHash, randomBytes }

/**
 * `message` padded to whole 64-byte blocks, as SHA-1 and SHA-256 both do:
 * 0x80, zeros to 56 mod 64, then the 64-bit big-endian bit length.
 */
function padMessage(message: Uint8Array): DataView {
  const padded = new Uint8Array((((message.length + 8) >> 6) + 1) << 6)
  padded.set(message)
  padded[message.length] = 0x80
  const view = new DataView(padded.buffer)
  const bits = message.length * 8
  view.setUint32(padded.length - 8, Math.floor(bits / 0x100000000))
  view.setUint32(padded.length - 4, bits >>> 0)
  return view
}

/** `words` as big-endian bytes. */
function wordsToBytes(words: Iterable<number>): Uint8Array {
  const list = [...words]
  const out = new Uint8Array(list.length * 4)
  const view = new DataView(out.buffer)
  list.forEach((word, i) => view.setUint32(i * 4, word))
  return out
}

/** SHA-1 (FIPS 180-4) of `message`, as 20 bytes. */
function sha1(message: Uint8Array): Uint8Array {
  const view = padMessage(message)
  let h0 = 0x67452301
  let h1 = 0xefcdab89
  let h2 = 0x98badcfe
  let h3 = 0x10325476
  let h4 = 0xc3d2e1f0
  const w = new Uint32Array(80)

  for (let offset = 0; offset < view.byteLength; offset += 64) {
    for (let i = 0; i < 16; i++) {
      w[i] = view.getUint32(offset + i * 4)
    }
    for (let i = 16; i < 80; i++) {
      const x = w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]
      w[i] = (x << 1) | (x >>> 31)
    }

    let a = h0
    let b = h1
    let c = h2
    let d = h3
    let e = h4
    for (let i = 0; i < 80; i++) {
      let f: number
      let k: number
      if (i < 20) {
        f = (b & c) | (~b & d)
        k = 0x5a827999
      } else if (i < 40) {
        f = b ^ c ^ d
        k = 0x6ed9eba1
      } else if (i < 60) {
        f = (b & c) | (b & d) | (c & d)
        k = 0x8f1bbcdc
      } else {
        f = b ^ c ^ d
        k = 0xca62c1d6
      }
      const t = (((a << 5) | (a >>> 27)) + f + e + k + w[i]) >>> 0
      e = d
      d = c
      c = (b << 30) | (b >>> 2)
      b = a
      a = t
    }

    h0 = (h0 + a) >>> 0
    h1 = (h1 + b) >>> 0
    h2 = (h2 + c) >>> 0
    h3 = (h3 + d) >>> 0
    h4 = (h4 + e) >>> 0
  }

  return wordsToBytes([h0, h1, h2, h3, h4])
}

/** SHA-256 round constants (FIPS 180-4, section 4.2.2). */
const SHA256_K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
  0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
  0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
  0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
  0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
  0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
  0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
  0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
  0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
])

const rotateRight = (x: number, n: number) => (x >>> n) | (x << (32 - n))

/** SHA-256 (FIPS 180-4) of `message`, as 32 bytes. */
function sha256(message: Uint8Array): Uint8Array {
  const view = padMessage(message)
  // Uint32Array elements wrap modulo 2^32 on assignment, like the spec's sums.
  const state = new Uint32Array([
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c,
    0x1f83d9ab, 0x5be0cd19,
  ])
  const w = new Uint32Array(64)

  for (let offset = 0; offset < view.byteLength; offset += 64) {
    for (let i = 0; i < 16; i++) {
      w[i] = view.getUint32(offset + i * 4)
    }
    for (let i = 16; i < 64; i++) {
      const x = w[i - 15]
      const y = w[i - 2]
      const s0 = rotateRight(x, 7) ^ rotateRight(x, 18) ^ (x >>> 3)
      const s1 = rotateRight(y, 17) ^ rotateRight(y, 19) ^ (y >>> 10)
      w[i] = w[i - 16] + s0 + w[i - 7] + s1
    }

    let [a, b, c, d, e, f, g, h] = state
    for (let i = 0; i < 64; i++) {
      const s1 = rotateRight(e, 6) ^ rotateRight(e, 11) ^ rotateRight(e, 25)
      const choice = (e & f) ^ (~e & g)
      const t1 = h + s1 + choice + SHA256_K[i] + w[i]
      const s0 = rotateRight(a, 2) ^ rotateRight(a, 13) ^ rotateRight(a, 22)
      const majority = (a & b) ^ (a & c) ^ (b & c)
      h = g
      g = f
      f = e
      e = (d + t1) >>> 0
      d = c
      c = b
      b = a
      a = (t1 + s0 + majority) >>> 0
    }

    ;[a, b, c, d, e, f, g, h].forEach((word, i) => {
      state[i] += word
    })
  }

  return wordsToBytes(state)
}

const HASHES = new Map([
  ['sha1', sha1],
  ['sha256', sha256],
])

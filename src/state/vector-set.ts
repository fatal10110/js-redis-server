import type {
  RedisVectorSetData,
  RedisVectorSetElement,
  StoredView,
  VectorQuantization,
} from './data-types'

// The vector math of the vector sets module (redis@8.0.0
// modules/vector-sets/hnsw.c, vset.c). It is all C `float`, so every step
// rounds to float32: `Math.fround` on an operation of two floats gives what the
// C operation does.

const { fround } = Math

/**
 * `applyProjection()`: `vector` reduced to `dim` components. The matrix follows
 * from the two dimensions alone, so nothing stores it.
 */
export function projectVector(vector: Float32Array, dim: number): Float32Array {
  const weight = projectionWeights(vector.length)
  const projected = new Float32Array(dim)
  for (let i = 0; i < dim; i++) {
    let sum = 0
    for (let j = 0; j < vector.length; j++) {
      sum = fround(sum + fround(weight(i, j) * vector[j]))
    }
    projected[i] = sum
  }
  return projected
}

/** `createProjectionMatrix()`, as the bytes a real server saves. */
export function projectionMatrix(inputDim: number, dim: number): Buffer {
  const weight = projectionWeights(inputDim)
  const matrix = new Float32Array(inputDim * dim)
  for (let i = 0; i < dim; i++) {
    for (let j = 0; j < inputDim; j++) matrix[i * inputDim + j] = weight(i, j)
  }
  return floatBytes(matrix)
}

/** The projection matrix's element at row `i`, column `j`. */
function projectionWeights(inputDim: number): (i: number, j: number) => number {
  const scale = fround(1 / Math.sqrt(inputDim))
  return (i, j) => (hasEvenBits(i & j) ? scale : -scale)
}

/** Whether an even number of the bits of `value` are set. */
function hasEvenBits(value: number): boolean {
  let even = true
  for (let rest = value; rest !== 0; rest &= rest - 1) even = !even
  return even
}

/** What `hnsw_node_new()` keeps of a vector, normalized and quantized. */
export type EncodedVector = Pick<
  RedisVectorSetElement,
  'vector' | 'l2' | 'range'
>

export function encodeVector(
  vector: Float32Array,
  quantization: VectorQuantization,
): EncodedVector {
  const { normalized, l2 } = normalize(vector)
  switch (quantization) {
    case 'f32':
      return { vector: floatBytes(normalized), l2, range: 0 }
    case 'int8':
      return { ...quantizeToInt8(normalized), l2 }
    case 'bin':
      return { vector: quantizeToBits(normalized), l2, range: 0 }
  }
}

/** `hnsw_normalize_vector()`; a zero vector stays as it is, its l2 1. */
function normalize(vector: Float32Array): {
  normalized: Float32Array
  l2: number
} {
  const square = (i: number) => fround(vector[i] * vector[i])
  let sum = 0
  let i = 0
  // Four at a time, as the C loop adds them: the order decides the rounding.
  for (; i + 3 < vector.length; i += 4) {
    let four = fround(square(i) + square(i + 1))
    four = fround(four + square(i + 2))
    four = fround(four + square(i + 3))
    sum = fround(sum + four)
  }
  for (; i < vector.length; i++) sum = fround(sum + square(i))
  if (sum === 0) return { normalized: vector, l2: 1 }

  const l2 = fround(Math.sqrt(sum))
  return { normalized: vector.map(x => x / l2), l2 }
}

/** `quantize_to_q8()`: -127..127 over the largest magnitude, the range. */
function quantizeToInt8(vector: Float32Array): {
  vector: Buffer
  range: number
} {
  let range = 0
  for (const x of vector) {
    // Not Math.max: a NaN component compares false here and is left out.
    if (Math.abs(x) > range) range = Math.abs(x)
  }

  const bytes = Buffer.alloc(vector.length)
  if (range === 0) return { vector: bytes, range }

  const scale = fround(127 / range)
  for (const [i, x] of vector.entries()) {
    // The range of a denormal vector makes the scale infinite, and the C cast
    // of what is then no number in int8 range gives 0.
    const quant = roundHalfAway(fround(x * scale))
    bytes.writeInt8(Number.isFinite(quant) ? quant : 0, i)
  }
  return { vector: bytes, range }
}

/** C `roundf()`. */
function roundHalfAway(x: number): number {
  return Math.sign(x) * Math.floor(Math.abs(x) + 0.5)
}

/** `quantize_to_bin()`: a bit per component, set for a positive one. */
function quantizeToBits(vector: Float32Array): Buffer {
  const bytes = Buffer.alloc(vectorByteLength(vector.length, 'bin'))
  for (const [i, x] of vector.entries()) {
    if (x > 0) bytes[i >> 3] |= 1 << (i & 7)
  }
  return bytes
}

function floatBytes(vector: Float32Array): Buffer {
  const bytes = Buffer.alloc(vector.length * 4)
  for (const [i, x] of vector.entries()) bytes.writeFloatLE(x, i * 4)
  return bytes
}

/** `hnsw_quants_bytes()`: the stored size of a vector; bits fill 64-bit words. */
export function vectorByteLength(
  dim: number,
  quantization: VectorQuantization,
): number {
  switch (quantization) {
    case 'f32':
      return dim * 4
    case 'int8':
      return dim
    case 'bin':
      return Math.ceil(dim / 64) * 8
  }
}

/** `hnsw_get_node_vector()`: the stored vector, back at its own length. */
export function decodeVector(
  { vector, l2, range }: StoredView<EncodedVector>,
  dim: number,
  quantization: VectorQuantization,
): number[] {
  const component = (i: number): number => {
    switch (quantization) {
      case 'f32':
        return fround(vector.readFloatLE(i * 4) * l2)
      case 'int8':
        return fround(fround(fround(vector.readInt8(i) * range) / 127) * l2)
      case 'bin':
        return vector[i >> 3] & (1 << (i & 7)) ? 1 : -1
    }
  }
  return Array.from({ length: dim }, (_, i) => component(i))
}

/** `hnsw_distance()`: from 0, the same direction, to 2, the opposite one. */
function vectorDistance(
  a: StoredView<EncodedVector>,
  b: StoredView<EncodedVector>,
  dim: number,
  quantization: VectorQuantization,
): number {
  switch (quantization) {
    case 'f32':
      return fround(1 - floatDotProduct(a.vector, b.vector, dim))
    case 'int8': {
      if (a.range === 0 || b.range === 0) return 1
      let dot = 0
      for (let i = 0; i < dim; i++) {
        dot += a.vector.readInt8(i) * b.vector.readInt8(i)
      }
      const scale = fround(fround(a.range / 127) * fround(b.range / 127))
      const distance = fround(1 - fround(fround(dot) * scale))
      return distance < 0 ? 0 : distance > 2 ? 2 : distance
    }
    case 'bin': {
      let opposite = 0
      for (const [i, byte] of a.vector.entries()) {
        for (let bits = byte ^ b.vector[i]; bits !== 0; bits &= bits - 1) {
          opposite++
        }
      }
      return fround((opposite * 2) / dim)
    }
  }
}

/** The dot product as `vectors_distance_float()` adds it up. */
function floatDotProduct(a: Buffer, b: Buffer, dim: number): number {
  const product = (i: number) =>
    fround(a.readFloatLE(i * 4) * b.readFloatLE(i * 4))
  const four = (i: number) => {
    const two = fround(product(i) + product(i + 1))
    return fround(fround(two + product(i + 2)) + product(i + 3))
  }
  // Two sums, of four products at a time: the order decides the rounding.
  let dot0 = 0
  let dot1 = 0
  let i = 0
  for (; i + 7 < dim; i += 8) {
    dot0 = fround(dot0 + four(i))
    dot1 = fround(dot1 + four(i + 4))
  }
  for (; i < dim; i++) dot0 = fround(dot0 + product(i))
  return fround(dot0 + dot1)
}

export type VectorNeighbor = {
  element: Buffer
  distance: number
}

/**
 * `hnsw_ground_truth_with_filter()`: the `limit` elements nearest to `query`,
 * nearest first, found by comparing it with every element. A `query` that is an
 * element of the set is not compared with itself, and those `accepts` refuses do
 * not count.
 */
export function nearestElements(
  set: StoredView<RedisVectorSetData>,
  query: StoredView<EncodedVector>,
  limit: number,
  accepts?: (element: StoredView<RedisVectorSetElement>) => boolean,
): VectorNeighbor[] {
  // `pq_push()`: the farthest first. Which of two equal distances is ahead, and
  // where a NaN goes, follows from the comparisons and from the order of the
  // scan, the newest element first.
  const queue: VectorNeighbor[] = []
  for (const stored of Array.from(set.elements.values()).reverse()) {
    if (stored === query) continue
    if (accepts && !accepts(stored)) continue
    const distance = vectorDistance(query, stored, set.dim, set.quantization)
    const neighbor = { element: stored.element, distance }
    if (queue.length < limit) {
      let i = queue.length
      while (i > 0 && queue[i - 1].distance < distance) i--
      queue.splice(i, 0, neighbor)
    } else if (!(distance >= queue[0].distance)) {
      let i = 0
      while (i + 1 < queue.length && queue[i + 1].distance > distance) i++
      queue.splice(i + 1, 0, neighbor)
      queue.shift()
    }
  }
  return queue.reverse()
}

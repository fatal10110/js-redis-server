import type {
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

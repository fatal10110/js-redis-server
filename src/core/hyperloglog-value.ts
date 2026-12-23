import { errors } from './redis-error'

/**
 * A HyperLogLog as real servers store it: a string of a 16-byte header, then
 * the 16384 registers as sparse opcodes or as packed 6-bit integers
 * (redis@7.2.4:src/hyperloglog.c, the same in 6.2.14 .. 8.0.0 and valkey
 * 8.0.0 / 9.0.0).
 *
 * Header: `HYLL`, the encoding, 3 unused bytes, and the cardinality PFCOUNT
 * last computed, little endian; the top bit of its last byte is set while that
 * count is stale.
 *
 * Sparse opcodes, each a run of registers:
 * - `00xxxxxx` ZERO: 1 to 64 registers at 0
 * - `01xxxxxx yyyyyyyy` XZERO: 1 to 16384 registers at 0
 * - `1vvvvvxx` VAL: 1 to 4 registers at a value of 1 to 32
 */
const HEADER_SIZE = 16
const MAGIC = Buffer.from('HYLL')
const ENCODING_OFFSET = 4
const CARDINALITY_OFFSET = 8
const STALE_OFFSET = 15
const STALE_BIT = 0x80

const DENSE = 0
const SPARSE = 1

const INDEX_BITS = 14
/** The registers of a HyperLogLog. */
export const HLL_REGISTERS = 1 << INDEX_BITS
/** The bits of a hash that are not the register index. */
const RANK_BITS = 64 - INDEX_BITS
const REGISTER_BITS = 6
const REGISTER_MASK = (1 << REGISTER_BITS) - 1
const DENSE_SIZE = HEADER_SIZE + (HLL_REGISTERS * REGISTER_BITS) / 8

const VAL_MAX_VALUE = 32
const VAL_MAX_LENGTH = 4
const ZERO_MAX_LENGTH = 64

/** The settings of the server a HyperLogLog is used on. */
export type HyperLogLogRules = {
  /** `hll-sparse-max-bytes`: a longer sparse value is made dense. */
  readonly sparseMaxBytes: number
  /** The `hyperloglog.overflow-check` gate. */
  readonly checksOverflow: boolean
}

/** Whether real servers take a string for a HyperLogLog (`isHLLObjectOrReply`). */
export function isHyperLogLogValue(value: Buffer): boolean {
  if (value.length < HEADER_SIZE || !value.subarray(0, 4).equals(MAGIC)) {
    return false
  }
  const encoding = value[ENCODING_OFFSET]
  return (
    encoding === SPARSE || (encoding === DENSE && value.length === DENSE_SIZE)
  )
}

type SparseRun = { size: number; length: number; value: number }

/** The opcode at `offset`. An XZERO cut short reads a 0, as an sds ends in one. */
function sparseRun(bytes: Buffer, offset: number): SparseRun {
  const byte = bytes[offset]
  if (byte & 0x80) {
    return { size: 1, length: (byte & 0x03) + 1, value: ((byte >> 2) & 31) + 1 }
  }
  if (byte & 0x40) {
    const low = bytes[offset + 1] ?? 0
    return { size: 2, length: (((byte & 0x3f) << 8) | low) + 1, value: 0 }
  }
  return { size: 1, length: byte + 1, value: 0 }
}

function valOpcode(value: number, length: number): number {
  return 0x80 | ((value - 1) << 2) | (length - 1)
}

/** The opcodes for `length` registers at 0; none for no register. */
function zeroOpcodes(length: number): number[] {
  if (length === 0) {
    return []
  }
  if (length > ZERO_MAX_LENGTH) {
    return [0x40 | ((length - 1) >> 8), (length - 1) & 0xff]
  }
  return [length - 1]
}

/**
 * The registers of a HyperLogLog, or null for a sparse value whose opcodes do
 * not cover them exactly. Without `checksOverflow`, VAL opcodes after the last
 * register are ignored (`hllMerge`, `hllSparseToDense`).
 */
export function hyperLogLogRegisters(
  value: Buffer,
  checksOverflow: boolean,
): Uint8Array | null {
  const registers = new Uint8Array(HLL_REGISTERS)
  if (value[ENCODING_OFFSET] === DENSE) {
    for (let i = 0; i < HLL_REGISTERS; i++) {
      registers[i] = denseRegister(value, i)
    }
    return registers
  }

  let index = 0
  let offset = HEADER_SIZE
  while (offset < value.length) {
    const run = sparseRun(value, offset)
    if (index + run.length > HLL_REGISTERS) {
      const ignored =
        run.value > 0 && index === HLL_REGISTERS && !checksOverflow
      return ignored ? registers : null
    }
    registers.fill(run.value, index, index + run.length)
    index += run.length
    offset += run.size
  }
  return index === HLL_REGISTERS ? registers : null
}

function denseRegister(value: Buffer, index: number): number {
  const bit = index * REGISTER_BITS
  const offset = HEADER_SIZE + (bit >> 3)
  const word = value[offset] | ((value[offset + 1] ?? 0) << 8)
  return (word >> (bit & 7)) & REGISTER_MASK
}

function setDenseRegister(value: Buffer, index: number, rank: number): void {
  const bit = index * REGISTER_BITS
  const shift = bit & 7
  const offset = HEADER_SIZE + (bit >> 3)
  const word = value[offset] | ((value[offset + 1] ?? 0) << 8)
  const updated = (word & ~(REGISTER_MASK << shift)) | (rank << shift)
  value[offset] = updated & 0xff
  // The last register ends with the last byte: nothing spills over.
  if (offset + 1 < value.length) {
    value[offset + 1] = updated >> 8
  }
}

const HASH_SEED = 0xadc83b19n
const HASH_MULTIPLIER = 0xc6a4a7935bd1e995n
const HASH_SHIFT = 47n

function multiply64(a: bigint, b: bigint): bigint {
  return BigInt.asUintN(64, a * b)
}

/** MurmurHash64A, with the seed of the HyperLogLog commands. */
function hash64(data: Buffer): bigint {
  let hash = HASH_SEED ^ multiply64(BigInt(data.length), HASH_MULTIPLIER)
  const tail = data.length - (data.length % 8)
  for (let offset = 0; offset < tail; offset += 8) {
    let block = multiply64(data.readBigUInt64LE(offset), HASH_MULTIPLIER)
    block ^= block >> HASH_SHIFT
    hash = multiply64(
      hash ^ multiply64(block, HASH_MULTIPLIER),
      HASH_MULTIPLIER,
    )
  }
  if (tail < data.length) {
    let rest = 0n
    for (let i = data.length - 1; i >= tail; i--) {
      rest = (rest << 8n) | BigInt(data[i])
    }
    hash = multiply64(hash ^ rest, HASH_MULTIPLIER)
  }
  hash ^= hash >> HASH_SHIFT
  hash = multiply64(hash, HASH_MULTIPLIER)
  return hash ^ (hash >> HASH_SHIFT)
}

/** The register an element falls in, and its rank: the trailing zeros, plus one. */
function elementRegister(element: Buffer): { index: number; rank: number } {
  const hash = hash64(element)
  let rest = hash >> BigInt(INDEX_BITS)
  let rank = 1
  while (rank <= RANK_BITS && (rest & 1n) === 0n) {
    rank++
    rest >>= 1n
  }
  return { index: Number(hash & BigInt(HLL_REGISTERS - 1)), rank }
}

// hllSigma and hllTau of Otmar Ertl's estimator (arXiv:1702.01284).
function sigma(x: number): number {
  if (x === 1) return Infinity
  let y = 1
  let z = x
  let previous: number
  do {
    x *= x
    previous = z
    z += x * y
    y += y
  } while (previous !== z)
  return z
}

function tau(x: number): number {
  if (x === 0 || x === 1) return 0
  let y = 1
  let z = 1 - x
  let previous: number
  do {
    x = Math.sqrt(x)
    previous = z
    y *= 0.5
    z -= (1 - x) * (1 - x) * y
  } while (previous !== z)
  return z / 3
}

const ALPHA_INF = 0.7213475204444817
const INT64_LIMIT = 2 ** 63

/** The cardinality the registers estimate (`hllCount`). */
export function estimateCardinality(registers: Uint8Array): bigint {
  const histogram = new Array<number>(REGISTER_MASK + 1).fill(0)
  for (const rank of registers) {
    histogram[rank]++
  }
  let z =
    HLL_REGISTERS *
    tau((HLL_REGISTERS - histogram[RANK_BITS + 1]) / HLL_REGISTERS)
  for (let rank = RANK_BITS; rank >= 1; rank--) {
    z += histogram[rank]
    z *= 0.5
  }
  z += HLL_REGISTERS * sigma(histogram[0] / HLL_REGISTERS)
  const estimate = Math.round((ALPHA_INF * HLL_REGISTERS * HLL_REGISTERS) / z)
  // Out of range, llroundl() answers the lowest int64.
  return estimate < INT64_LIMIT ? BigInt(estimate) : -(2n ** 63n)
}

/** A HyperLogLog value being read or changed; {@link value} is its string. */
export class HyperLogLog {
  constructor(
    public value: Buffer,
    private readonly rules: HyperLogLogRules,
  ) {}

  /** An empty HyperLogLog, which is sparse: one XZERO over every register. */
  static create(rules: HyperLogLogRules): HyperLogLog {
    const value = Buffer.alloc(HEADER_SIZE + 2)
    MAGIC.copy(value)
    value[ENCODING_OFFSET] = SPARSE
    value.set(zeroOpcodes(HLL_REGISTERS), HEADER_SIZE)
    return new HyperLogLog(value, rules)
  }

  get dense(): boolean {
    return this.value[ENCODING_OFFSET] === DENSE
  }

  /** The count stored in the header, or null once it is stale. */
  get storedCount(): bigint | null {
    return this.value[STALE_OFFSET] & STALE_BIT
      ? null
      : this.value.readBigUInt64LE(CARDINALITY_OFFSET)
  }

  storeCount(count: bigint): void {
    this.value.writeBigInt64LE(count, CARDINALITY_OFFSET)
  }

  /** Marks the stored count stale, leaving its other bits. */
  invalidateCount(): void {
    this.value[STALE_OFFSET] |= STALE_BIT
  }

  /** The registers. Throws INVALIDOBJ for a corrupted sparse value. */
  registers(): Uint8Array {
    const registers = hyperLogLogRegisters(
      this.value,
      this.rules.checksOverflow,
    )
    if (registers === null) {
      throw errors.corruptedHll()
    }
    return registers
  }

  /**
   * The opcodes of a sparse value as PFDEBUG DECODE prints them: `z:<length>`
   * for ZERO, `Z:<length>` for XZERO, `v:<value>,<length>` for VAL. They are
   * not checked to cover the registers.
   */
  describeOpcodes(): string {
    const opcodes: string[] = []
    let offset = HEADER_SIZE
    while (offset < this.value.length) {
      const { size, length, value } = sparseRun(this.value, offset)
      if (value > 0) {
        opcodes.push(`v:${value},${length}`)
      } else {
        opcodes.push(`${size === 2 ? 'Z' : 'z'}:${length}`)
      }
      offset += size
    }
    return opcodes.join(' ')
  }

  /**
   * The estimated cardinality. Every release refuses VAL opcodes after the
   * last register here (`hllSparseRegHisto`).
   */
  count(): bigint {
    const registers = hyperLogLogRegisters(this.value, true)
    if (registers === null) {
      throw errors.corruptedHll()
    }
    return estimateCardinality(registers)
  }

  /** Adds an element; true when a register grew. */
  add(element: Buffer): boolean {
    const { index, rank } = elementRegister(element)
    return this.raise(index, rank)
  }

  /** Raises a register to `rank`; false when it is that high already. */
  raise(index: number, rank: number): boolean {
    if (!this.dense) {
      return this.raiseSparse(index, rank)
    }
    if (denseRegister(this.value, index) >= rank) {
      return false
    }
    setDenseRegister(this.value, index, rank)
    return true
  }

  /** Converts to the dense encoding, keeping the rest of the header. */
  makeDense(): void {
    if (this.dense) {
      return
    }
    const registers = this.registers()
    const dense = Buffer.alloc(DENSE_SIZE)
    this.value.copy(dense, 0, 0, HEADER_SIZE)
    dense[ENCODING_OFFSET] = DENSE
    for (let i = 0; i < HLL_REGISTERS; i++) {
      setDenseRegister(dense, i, registers[i])
    }
    this.value = dense
  }

  // hllSparseSet, step by step: which opcodes a value ends up with depends on
  // the order of the additions and on how each one splits and merges them.
  private raiseSparse(index: number, rank: number): boolean {
    if (rank > VAL_MAX_VALUE) {
      return this.promote(index, rank)
    }

    // The opcode that covers the register, and the one before it.
    let offset = HEADER_SIZE
    let previous = HEADER_SIZE
    let first = 0
    let run: SparseRun | undefined
    while (offset < this.value.length) {
      run = sparseRun(this.value, offset)
      if (index < first + run.length) break
      previous = offset
      offset += run.size
      first += run.length
    }
    if (run === undefined || offset >= this.value.length) {
      throw errors.corruptedHll()
    }
    if (run.value >= rank) {
      return false
    }

    const before = index - first
    const after = run.length - before - 1
    const { value } = run
    const fill = (length: number): number[] => {
      if (value === 0) return zeroOpcodes(length)
      return length === 0 ? [] : [valOpcode(value, length)]
    }
    const opcodes = [...fill(before), valOpcode(rank, 1), ...fill(after)]
    const length = this.value.length + opcodes.length - run.size
    if (opcodes.length > run.size && length > this.rules.sparseMaxBytes) {
      return this.promote(index, rank)
    }
    // Cut to length: an XZERO cut short lends the byte it lacks.
    this.value = Buffer.concat([
      this.value.subarray(0, offset),
      Buffer.from(opcodes),
      this.value.subarray(offset + run.size),
    ]).subarray(0, length)

    this.mergeVals(previous)
    this.invalidateCount()
    return true
  }

  /** Joins neighbouring VAL opcodes of one value, over 5 steps from `offset`. */
  private mergeVals(offset: number): void {
    for (let step = 0; step < 5 && offset < this.value.length; step++) {
      const run = sparseRun(this.value, offset)
      if (run.value > 0 && offset + 1 < this.value.length) {
        const next = sparseRun(this.value, offset + 1)
        const length = run.length + next.length
        if (next.value === run.value && length <= VAL_MAX_LENGTH) {
          this.value = Buffer.concat([
            this.value.subarray(0, offset),
            Buffer.from([valOpcode(run.value, length)]),
            this.value.subarray(offset + 2),
          ])
          continue
        }
      }
      offset += run.size
    }
  }

  private promote(index: number, rank: number): boolean {
    this.makeDense()
    return this.raise(index, rank)
  }
}

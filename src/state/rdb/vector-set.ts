import type {
  RedisVectorSetData,
  RedisVectorSetElement,
  StoredView,
  VectorQuantization,
} from '../data-types'
import { projectionMatrix, vectorByteLength } from '../vector-set'
import { RdbFormatError, type RdbReader, type RdbWriter } from './io'

// The body of a vector set in an RDB file or DUMP payload: a module value
// (redis@8.0.0 rdb.c `rdbSaveObject`, OBJ_MODULE) that `VectorSetRdbSave()`
// (modules/vector-sets/vset.c:1690) fills. The mock keeps no HNSW graph, so it
// writes each element as a node of level 0 without links, and skips the links
// of a payload it reads.

/** `moduleTypeEncodeId("vectorset", 0)`. */
const MODULE_ID = 0xbde72da2bb1eb400n
const OPCODE_EOF = 0
const OPCODE_UINT = 2
const OPCODE_STRING = 5

const FLAG_PROJECTION = 1
const FLAG_ATTRIBUTES = 2

/** By `HNSW_QUANT_*` number. */
const QUANTIZATIONS: readonly VectorQuantization[] = ['f32', 'int8', 'bin']

export function writeVectorSet(
  w: RdbWriter,
  set: StoredView<RedisVectorSetData>,
): void {
  const uint = (value: number | bigint) => w.len(OPCODE_UINT).len(value)
  const string = (value: Buffer) => w.len(OPCODE_STRING).string(value)
  const elements = Array.from(set.elements.values())
  const hasAttributes = elements.some(({ attributes }) => attributes)

  w.len(MODULE_ID)
  uint(set.dim)
  uint(elements.length)
  uint(QUANTIZATIONS.indexOf(set.quantization) | (set.m << 8))
  uint(
    (set.inputDim ? FLAG_PROJECTION : 0) |
      (hasAttributes ? FLAG_ATTRIBUTES : 0),
  )
  if (set.inputDim) {
    uint(set.inputDim)
    string(projectionMatrix(set.inputDim, set.dim))
  }
  // The node list starts at the newest element.
  for (const element of elements.reverse()) {
    string(element.element)
    if (hasAttributes) string(element.attributes ?? Buffer.alloc(0))
    string(element.vector)
    // The node: its id, level, links and link slots, then two floats.
    const params = [element.nodeId, 0, 0, set.m * 2, floatPair(element)]
    uint(params.length)
    params.forEach(uint)
  }
  w.len(OPCODE_EOF)
}

/** The set, its `uid` left at 0 for the server that loads it to assign. */
export function readVectorSet(r: RdbReader): RedisVectorSetData {
  const expect = (opcode: number) => {
    if (r.len() !== opcode) throw new RdbFormatError()
  }
  const bigUint = () => {
    expect(OPCODE_UINT)
    return r.bigLen()
  }
  const uint = () => {
    expect(OPCODE_UINT)
    return r.len()
  }
  const string = () => {
    expect(OPCODE_STRING)
    return r.string()
  }

  if (r.bigLen() !== MODULE_ID) throw new RdbFormatError()
  const dim = uint()
  const count = uint()
  const config = uint()
  const flags = uint()
  const quantization = QUANTIZATIONS[config & 0xff]
  if (!quantization) throw new RdbFormatError()

  let inputDim = 0
  if (flags & FLAG_PROJECTION) {
    inputDim = uint()
    if (string().length !== inputDim * dim * 4) throw new RdbFormatError()
  }

  const elements = new Map<string, RedisVectorSetElement>()
  let lastNodeId = 0
  for (let i = 0; i < count; i++) {
    const element = string()
    const attributes = flags & FLAG_ATTRIBUTES ? string() : undefined
    const vector = string()
    if (vector.length !== vectorByteLength(dim, quantization)) {
      throw new RdbFormatError()
    }
    const paramCount = uint()
    if (paramCount < 2) throw new RdbFormatError()
    const nodeId = uint()
    let floats = 0n
    for (let param = 1; param < paramCount; param++) floats = bigUint()
    lastNodeId = Math.max(lastNodeId, nodeId)
    elements.set(element.toString('hex'), {
      element,
      nodeId,
      vector,
      ...readFloatPair(floats),
      ...(attributes?.length && { attributes }),
    })
  }
  expect(OPCODE_EOF)

  return {
    type: 'vectorset',
    uid: 0,
    quantization,
    m: (config >> 8) & 0xffff || 16,
    dim,
    inputDim,
    lastNodeId,
    elements,
  }
}

/** The l2 in the low half and the range in the high one, as float bits. */
function floatPair({
  l2,
  range,
}: Pick<RedisVectorSetElement, 'l2' | 'range'>): bigint {
  const bytes = Buffer.alloc(8)
  bytes.writeFloatLE(l2, 0)
  bytes.writeFloatLE(range, 4)
  return bytes.readBigUInt64LE()
}

function readFloatPair(
  value: bigint,
): Pick<RedisVectorSetElement, 'l2' | 'range'> {
  const bytes = Buffer.alloc(8)
  bytes.writeBigUInt64LE(value)
  return { l2: bytes.readFloatLE(0), range: bytes.readFloatLE(4) }
}

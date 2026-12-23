import { asciiUpperCase } from '../core/ascii-case'
import { defineCommand } from '../core/command-definition'
import type { CompatibilityProfile } from '../core/compatibility'
import { bitfieldGetKeys } from '../core/key-specs'
import type { RedisExecutionContext } from '../core/redis-context'
import { t, type CommandSchema } from '../core/command-schema'
import { parseInt64 } from '../core/int64'
import { WrongNumberOfArgumentsError, errors } from '../core/redis-error'
import { RedisResult } from '../core/redis-result'
import { RedisValue } from '../core/redis-value'
import { ensureStringOrMissing, integer, parseInt64Token } from './helpers'
import { MAX_MATERIALISABLE_LENGTH } from './strings'

const EMPTY = Buffer.alloc(0)

// --- shared bit helpers ----------------------------------------------------

// `Math.floor(/8)` rather than `>>> 3` throughout: a raised proto-max-bulk-len
// makes offsets past 2^32 reachable, and JS bit shifts truncate to 32 bits.
// `& 7` is safe at any magnitude — it keeps the low three bits either way.
function byteIndexOf(bitIndex: number): number {
  return Math.floor(bitIndex / 8)
}

function getBit(buf: Buffer, bitIndex: number): number {
  const byteIndex = byteIndexOf(bitIndex)
  if (byteIndex >= buf.length) {
    return 0
  }
  return (buf[byteIndex]! >> (7 - (bitIndex & 7))) & 1
}

/**
 * Allocate a bitmap buffer, turning an allocation failure into the ordinary
 * Redis size error rather than a `RangeError` that escapes the command-error
 * path and drops the connection.
 *
 * {@link assertBitOffsetWithinLimit} already keeps requests at or below
 * {@link MAX_MATERIALISABLE_LENGTH}; this is the backstop for a host too short
 * on memory to honour even that. Mirrors `allocateStringBuffer` in ./strings.ts.
 */
function allocateBitmapBuffer(size: number): Buffer<ArrayBuffer> {
  try {
    return Buffer.alloc(size)
  } catch {
    throw errors.stringExceedsMaxSize()
  }
}

function byteAt(buf: Buffer, index: number): number {
  return index < buf.length ? buf[index]! : 0
}

/**
 * Parse a bit offset and check it against the live `proto-max-bulk-len`.
 *
 * Redis caps the offset by the *byte* it addresses: `(offset >> 3) >=
 * server.proto_max_bulk_len` is rejected (bitops.c,
 * `getBitOffsetFromArgument`). At the 512MB default that is exactly "offset <
 * 2^32", which is why a hardcoded ceiling was indistinguishable until
 * `proto-max-bulk-len` became a live setting (#415). A field may still spill
 * one type-width past the ceiling, growing the buffer — Redis allows that too.
 *
 * Callers run this at *execute* time, not while parsing arguments, because the
 * limit is server state; that also matches Redis, where every bit-offset error
 * is a runtime error (so inside MULTI the command queues and fails at EXEC).
 * Ground-truthed against redis-server 6.2.24, 7.2.16 and 8.0.6.
 */
function parseBitOffset(
  token: Buffer | undefined,
  protoMaxBulkLen: bigint,
  access: OffsetAccess,
): number {
  if (!token) {
    throw errors.bitOffset()
  }
  const offset = parseInt64Token(token, errors.bitOffset)
  assertBitOffsetWithinLimit(offset, protoMaxBulkLen, access)
  return Number(offset)
}

/**
 * Whether the operation an offset belongs to can grow the string. Only writes
 * allocate; a read past the end of the value simply sees zero bits.
 */
type OffsetAccess = 'read' | 'write'

/**
 * @see parseBitOffset — the shared `offset < 0 || (offset >> 3) >= limit` check.
 *
 * For a *write* the effective limit is the lower of `proto-max-bulk-len` and
 * {@link MAX_MATERIALISABLE_LENGTH}, exactly as `assertWithinProtoMaxBulkLen`
 * in ./strings.ts caps `APPEND` / `SETRANGE`. Without that second term,
 * raising `proto-max-bulk-len` past 512MB would let one SETBIT or BITFIELD
 * SET/INCRBY allocate unbounded memory inside the test process — and
 * `Buffer.alloc` is no backstop, since `buffer.constants.MAX_LENGTH` is 2^53-1
 * on Node 22. That is a deliberate divergence: real Redis would allocate.
 *
 * A *read* (GETBIT, BITFIELD GET) keeps only Redis' own ceiling. It never
 * allocates, in Redis or here, so capping it would add a divergence that makes
 * nothing safer — just as ./strings.ts caps the string writers but not
 * `GETRANGE`. Ground-truthed with `proto-max-bulk-len 629145600` on redis
 * 6.2.24, 7.2.16 and 8.0.6: `GETBIT k 4294967296` answers `0` on all three.
 */
function assertBitOffsetWithinLimit(
  offset: bigint,
  protoMaxBulkLen: bigint,
  access: OffsetAccess,
): void {
  const limit =
    access === 'write' && MAX_MATERIALISABLE_LENGTH < protoMaxBulkLen
      ? MAX_MATERIALISABLE_LENGTH
      : protoMaxBulkLen
  if (offset < 0n || offset >> 3n >= limit) {
    throw errors.bitOffset()
  }
}

// Normalize a [start, end] range (Redis semantics, shared by BITCOUNT/BITPOS).
// `size` is the number of addressable units (bytes for BYTE mode, bits for BIT
// mode). Returns null when the range is empty.
function resolveRange(
  start: bigint,
  end: bigint,
  size: number,
): [first: number, last: number] | null {
  const length = BigInt(size)
  if (start < 0n) start += length
  if (end < 0n) end += length
  if (start < 0n) start = 0n
  if (end < 0n) end = 0n
  if (end >= length) end = length - 1n
  if (start > end) {
    return null
  }
  return [Number(start), Number(end)]
}

const POPCOUNT = Uint8Array.from({ length: 256 }, (_, byte) => {
  let count = 0
  for (let rest = byte; rest !== 0; rest >>= 1) {
    count += rest & 1
  }
  return count
})

// Count set bits within the inclusive bit range [firstBit, lastBit], which
// lies inside `buf`.
function countBits(buf: Buffer, firstBit: number, lastBit: number): number {
  const first = byteIndexOf(firstBit)
  const last = byteIndexOf(lastBit)
  let count = 0
  for (let i = first; i <= last; i++) {
    count += POPCOUNT[buf[i]!]!
  }
  // Take back the bits of the two edge bytes that are outside the range.
  const before = buf[first]! & ~(0xff >> (firstBit & 7))
  const after = buf[last]! & (0xff >> ((lastBit & 7) + 1))
  return count - POPCOUNT[before]! - POPCOUNT[after]!
}

// The first bit equal to `bit` within the inclusive bit range [firstBit,
// lastBit], which lies inside `buf`; -1 when there is none.
function findBit(
  buf: Buffer,
  bit: number,
  firstBit: number,
  lastBit: number,
): number {
  const byteWithout = bit === 1 ? 0x00 : 0xff
  const last = byteIndexOf(lastBit)
  for (let byte = byteIndexOf(firstBit); byte <= last; byte++) {
    if (buf[byte] === byteWithout) continue
    const from = Math.max(firstBit, byte * 8)
    const to = Math.min(lastBit, byte * 8 + 7)
    for (let i = from; i <= to; i++) {
      if (getBit(buf, i) === bit) return i
    }
  }
  return -1
}

// --- SETBIT / GETBIT -------------------------------------------------------

// The offset and the bit are kept as raw tokens: both are validated at execute
// time, because the offset's ceiling depends on the live `proto-max-bulk-len`
// and Redis reports an out-of-range offset *before* an invalid bit value.
type SetBitArgs = { key: Buffer; offset: Buffer; value: Buffer }

function parseBitValue(token: Buffer): number {
  const raw = token.toString()
  if (raw !== '0' && raw !== '1') {
    throw errors.bitValue()
  }
  return Number(raw)
}

export const setbitCommand = defineCommand({
  name: 'setbit',
  schema: t.custom(
    { min: 3, max: 3, keys: [0] },
    (input, index, ctx): { value: SetBitArgs; nextIndex: number } => {
      if (input.length - index !== 3) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      return {
        value: {
          key: input[index]!,
          offset: input[index + 1]!,
          value: input[index + 2]!,
        },
        nextIndex: index + 3,
      }
    },
  ),
  flags: ['write', 'denyoom'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const offset = parseBitOffset(
      args.offset,
      ctx.server.protoMaxBulkLen,
      'write',
    )
    const value = parseBitValue(args.value)
    const existing = ensureStringOrMissing(ctx.db, args.key)
    const byteIndex = byteIndexOf(offset)
    const bitMask = 1 << (7 - (offset & 7))

    const current = existing ?? EMPTY
    const requiredSize = byteIndex + 1
    // A missing key counts as grown: at least one byte is needed.
    const grown = requiredSize > current.length
    // Never the stored buffer itself, which an earlier reply may still hold.
    const target = grown
      ? allocateBitmapBuffer(requiredSize)
      : Buffer.from(current)
    if (grown) {
      current.copy(target, 0)
    }

    const oldBit = (target[byteIndex]! & bitMask) === 0 ? 0 : 1
    if (value === 1) {
      target[byteIndex]! |= bitMask
    } else {
      target[byteIndex]! &= ~bitMask
    }

    // A write that changes nothing still leaves a raw string behind.
    ctx.db.setString(args.key, target, {
      keepTtl: true,
      encoding: 'raw',
      unsignalled:
        !grown &&
        oldBit === value &&
        ctx.server.profile.has('bitmap.noop-write-unsignalled'),
    })
    return integer(oldBit)
  },
})

type GetBitArgs = { key: Buffer; offset: Buffer }

const getBitOffset = (args: GetBitArgs, ctx: RedisExecutionContext) =>
  parseBitOffset(args.offset, ctx.server.protoMaxBulkLen, 'read')

export const getbitCommand = defineCommand({
  name: 'getbit',
  schema: t.custom(
    { min: 2, max: 2, keys: [0] },
    (input, index, ctx): { value: GetBitArgs; nextIndex: number } => {
      if (input.length - index !== 2) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      return {
        value: { key: input[index]!, offset: input[index + 1]! },
        nextIndex: index + 2,
      }
    },
  ),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  checkBeforeLookup: getBitOffset,
  execute: (args, ctx) => {
    const offset = getBitOffset(args, ctx)
    const existing = ensureStringOrMissing(ctx.db, args.key)
    if (!existing) {
      return integer(0)
    }
    return integer(getBit(existing, offset))
  },
})

// --- BITCOUNT --------------------------------------------------------------

// `end` is absent for Valkey 8's `BITCOUNT key start` and for BITPOS without
// an end: the last byte.
type BitRange = { start: bigint; end?: bigint; bit: boolean }

/**
 * The arguments after the key (and BITPOS' bit) stay raw tokens, because when
 * they are read depends on the profile. From Redis 7.4 / Valkey 8.0 a bad one
 * is reported before the key is looked up, so the schema already runs the
 * range parser for its errors. Before that Redis looks the key up first: a
 * missing or wrong-type key answers whatever the range says, and `execute`
 * alone parses it.
 */
type BitCountArgs = { key: Buffer; range: readonly Buffer[] }

function parseBitCountRange(
  tokens: readonly Buffer[],
  profile: CompatibilityProfile,
): BitRange | undefined {
  if (tokens.length === 0) {
    return undefined
  }
  const valkeyOrder = profile.has('bitcount.start-only')
  if (tokens.length === 1 && valkeyOrder) {
    return { start: parseInt64Token(tokens[0]!), bit: false }
  }
  if (tokens.length !== 2 && tokens.length !== 3) {
    throw errors.syntax()
  }
  // Without BYTE|BIT (Redis 6.2) a fourth argument is a syntax error
  // before either index is read.
  if (tokens.length === 3 && !profile.has('bit.byte-bit-range')) {
    throw errors.syntax()
  }
  const start = parseInt64Token(tokens[0]!)
  // Valkey 8 reads the unit before the end; Redis reads the end first.
  if (valkeyOrder) {
    const bit = parseRangeUnit(tokens[2])
    return { start, end: parseInt64Token(tokens[1]!), bit }
  }
  const end = parseInt64Token(tokens[1]!)
  // Redis 7.0 / 7.2 answer 0 for this range before they read the unit
  // (redis@7.2.4 bitops.c:819-831).
  if (
    isReversedNegativeRange(start, end) &&
    !profile.has('bitmap.range-before-lookup')
  ) {
    return { start, end, bit: false }
  }
  return { start, end, bit: parseRangeUnit(tokens[2]) }
}

// BITCOUNT answers 0 for such a range as given. BITPOS has no such check: it
// clamps both indexes first, which may leave the first byte in range.
function isReversedNegativeRange(start: bigint, end: bigint): boolean {
  return start < 0n && end < 0n && start > end
}

export const bitcountCommand = defineCommand({
  name: 'bitcount',
  schema: t.custom(
    { min: 1, keys: [0] },
    (input, index, ctx): { value: BitCountArgs; nextIndex: number } => {
      const key = input[index]
      if (!key) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      const range = input.slice(index + 1)
      if (ctx.profile.has('bitmap.range-before-lookup')) {
        parseBitCountRange(range, ctx.profile)
      }
      return { value: { key, range }, nextIndex: input.length }
    },
  ),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const existing = ensureStringOrMissing(ctx.db, args.key)
    if (!existing) {
      return integer(0)
    }

    const range = parseBitCountRange(args.range, ctx.server.profile)
    const { start, end, bit } = range ?? { start: 0n, end: -1n, bit: false }
    if (isReversedNegativeRange(start, end ?? -1n)) {
      return integer(0)
    }
    const bits = resolveBitRange(existing, start, end ?? -1n, bit)
    if (!bits) {
      return integer(0)
    }
    return integer(countBits(existing, bits[0], bits[1]))
  },
})

// --- BITPOS ----------------------------------------------------------------

/** `range` is raw for the same reason as in {@link BitCountArgs}. */
type BitPosArgs = { key: Buffer; bit: number; range: readonly Buffer[] }

function parseBitPosRange(
  tokens: readonly Buffer[],
  profile: CompatibilityProfile,
): BitRange {
  // Without BYTE|BIT (Redis 6.2) the unit is one argument too many.
  const max = profile.has('bit.byte-bit-range') ? 3 : 2
  if (tokens.length > max) {
    throw errors.syntax()
  }
  const [startToken, endToken, unitToken] = tokens
  const start = startToken ? parseInt64Token(startToken) : 0n
  // Unlike Redis' BITCOUNT, the unit is read before the end.
  const bit = parseRangeUnit(unitToken)
  const end = endToken ? parseInt64Token(endToken) : undefined
  return { start, end, bit }
}

export const bitposCommand = defineCommand({
  name: 'bitpos',
  schema: t.custom(
    { min: 2, keys: [0] },
    (input, index, ctx): { value: BitPosArgs; nextIndex: number } => {
      const key = input[index]
      const bitToken = input[index + 1]
      if (!key || !bitToken) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      // The bit is read before the lookup on every version.
      const bit = parseInt64Token(bitToken)
      if (bit !== 0n && bit !== 1n) {
        throw errors.bitPosBit()
      }
      const range = input.slice(index + 2)
      if (ctx.profile.has('bitmap.range-before-lookup')) {
        parseBitPosRange(range, ctx.profile)
      }
      return {
        value: { key, bit: Number(bit), range },
        nextIndex: input.length,
      }
    },
  ),
  flags: ['readonly'],
  keys: args => [args.key],
  execute: (args, ctx) => {
    const existing = ensureStringOrMissing(ctx.db, args.key)
    if (!existing) {
      // A missing key reads as endless zero bits. An existing empty string
      // does not: it has no bits, so neither value is found.
      return integer(args.bit === 0 ? 0 : -1)
    }

    const { start, end, bit } = parseBitPosRange(args.range, ctx.server.profile)
    const bits = resolveBitRange(existing, start, end ?? -1n, bit)
    if (!bits) {
      return integer(-1)
    }
    const position = findBit(existing, args.bit, bits[0], bits[1])
    // Not found. When looking for a clear bit without an explicit end, the
    // string is treated as zero-padded on the right, so the answer is the
    // first bit past the searched range.
    if (position === -1 && args.bit === 0 && end === undefined) {
      return integer(bits[1] + 1)
    }
    return integer(position)
  },
})

// Resolve a BYTE or BIT range against `buf`, to bit positions.
function resolveBitRange(
  buf: Buffer,
  start: bigint,
  end: bigint,
  bit: boolean,
): [firstBit: number, lastBit: number] | null {
  if (bit) {
    return resolveRange(start, end, buf.length * 8)
  }
  const bytes = resolveRange(start, end, buf.length)
  return bytes && [bytes[0] * 8, bytes[1] * 8 + 7]
}

// Parse the optional BYTE|BIT modifier shared by BITCOUNT/BITPOS. Returns true
// for BIT mode, false for BYTE mode (the default). Callers refuse the extra
// argument themselves where the profile has no modifier (Redis 6.2).
function parseRangeUnit(token: Buffer | undefined): boolean {
  if (!token) {
    return false
  }
  const unit = asciiUpperCase(token.toString())
  if (unit === 'BYTE') return false
  if (unit === 'BIT') return true
  throw errors.syntax()
}

// --- BITOP -----------------------------------------------------------------

type BitOp = 'AND' | 'OR' | 'XOR' | 'NOT'
type BitOpArgs = { op: BitOp; destKey: Buffer; sourceKeys: Buffer[] }

export const bitopCommand = defineCommand({
  name: 'bitop',
  notifyEvent: 'set',
  schema: t.custom(
    { min: 3, keys: [1], keyRange: { start: 2, step: 1, last: -1 } },
    (input, index, ctx): { value: BitOpArgs; nextIndex: number } => {
      const opToken = input[index]
      const destKey = input[index + 1]
      const sourceKeys = input.slice(index + 2)
      if (!opToken || !destKey || sourceKeys.length === 0) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      const op = asciiUpperCase(opToken.toString())
      if (op !== 'AND' && op !== 'OR' && op !== 'XOR' && op !== 'NOT') {
        throw errors.syntax()
      }
      if (op === 'NOT' && sourceKeys.length !== 1) {
        throw errors.bitOpNotSingleKey()
      }
      return {
        value: { op, destKey, sourceKeys },
        nextIndex: input.length,
      }
    },
  ),
  flags: ['write', 'denyoom'],
  keys: args => [args.destKey, ...args.sourceKeys],
  execute: (args, ctx) => {
    const sources = args.sourceKeys.map(
      key => ensureStringOrMissing(ctx.db, key) ?? EMPTY,
    )
    const maxLen = sources.reduce((max, buf) => Math.max(max, buf.length), 0)

    if (maxLen === 0) {
      ctx.db.delete(args.destKey)
      return integer(0)
    }

    const result = Buffer.alloc(maxLen)
    if (args.op === 'NOT') {
      const src = sources[0]!
      for (let i = 0; i < maxLen; i++) {
        result[i] = ~byteAt(src, i) & 0xff
      }
    } else {
      for (let i = 0; i < maxLen; i++) {
        let acc = byteAt(sources[0]!, i)
        for (let j = 1; j < sources.length; j++) {
          const value = byteAt(sources[j]!, i)
          if (args.op === 'AND') acc &= value
          else if (args.op === 'OR') acc |= value
          else acc ^= value
        }
        result[i] = acc
      }
    }

    ctx.db.setString(args.destKey, result, { encoding: 'raw' })
    return integer(maxLen)
  },
})

// --- BITFIELD / BITFIELD_RO ------------------------------------------------

type FieldType = { signed: boolean; bits: number }
type Overflow = 'WRAP' | 'SAT' | 'FAIL'
type BitFieldOp =
  | { kind: 'GET'; type: FieldType; offset: number }
  | {
      kind: 'SET'
      type: FieldType
      offset: number
      operand: bigint
      overflow: Overflow
    }
  | {
      kind: 'INCRBY'
      type: FieldType
      offset: number
      operand: bigint
      overflow: Overflow
    }
/**
 * BITFIELD's operation list is kept as raw tokens and validated at execute
 * time, because a field offset is bounded by the live `proto-max-bulk-len`.
 *
 * That also matches Redis, which parses and validates the whole operation list
 * inside the command (bitops.c, `bitfieldGeneric`) before running any of it, so
 * a rejected op anywhere in the list leaves the key untouched. The parse pass
 * walks the ops in argument order and, for each one, checks first that enough
 * arguments remain for it (a short op is `ERR syntax error`, before its type is
 * even read), then its type, offset and value. `OVERFLOW` is checked where it
 * appears. The one exception to argument order is BITFIELD_RO's GET-only
 * restriction, which Redis applies in a *second* pass once everything has
 * parsed; see {@link parseBitFieldOps}.
 */
type BitFieldArgs = {
  key: Buffer
  tokens: readonly Buffer[]
  readonly: boolean
}

function parseFieldType(token: Buffer | undefined): FieldType {
  if (!token) {
    throw errors.syntax()
  }
  const match = /^([iu])([1-9]\d*)$/.exec(token.toString())
  if (!match) {
    throw errors.bitfieldType()
  }
  const signed = match[1] === 'i'
  const bits = Number(match[2])
  const maxBits = signed ? 64 : 63
  if (bits < 1 || bits > maxBits) {
    throw errors.bitfieldType()
  }
  return { signed, bits }
}

function parseFieldOffset(
  token: Buffer | undefined,
  bits: number,
  protoMaxBulkLen: bigint,
  access: OffsetAccess,
): number {
  if (!token) {
    throw errors.syntax()
  }
  let raw = token.toString()
  const useWidth = raw.startsWith('#')
  if (useWidth) {
    raw = raw.slice(1)
  }
  const index = parseInt64(raw)
  if (index === undefined) {
    throw errors.bitOffset()
  }
  // Redis multiplies a `#<index>` offset by the type width, wrapping past an
  // int64, and only then checks the sign and the proto-max-bulk-len ceiling.
  const offset = useWidth ? BigInt.asIntN(64, index * BigInt(bits)) : index
  assertBitOffsetWithinLimit(offset, protoMaxBulkLen, access)
  return Number(offset)
}

function parseFieldValue(token: Buffer | undefined): bigint {
  if (!token) {
    throw errors.syntax()
  }
  return parseInt64Token(token)
}

function parseBitFieldOps(
  input: readonly Buffer[],
  readonly: boolean,
  protoMaxBulkLen: bigint,
): BitFieldOp[] {
  const ops: BitFieldOp[] = []
  let overflow: Overflow = 'WRAP'
  let cursor = 0

  while (cursor < input.length) {
    const sub = asciiUpperCase(input[cursor]!.toString())
    // Arguments left after the subcommand itself. Redis gates every
    // subcommand on this *before* parsing any of its arguments, so a short op
    // is a syntax error whatever its type token says: `BITFIELD k GET x9`
    // answers `ERR syntax error`, not the bitfield-type error. Verified on
    // redis 6.2.24, 7.2.16 and 8.0.6.
    const remaining = input.length - cursor - 1

    if (sub === 'OVERFLOW' && remaining >= 1) {
      const mode = asciiUpperCase(input[cursor + 1]!.toString())
      if (mode !== 'WRAP' && mode !== 'SAT' && mode !== 'FAIL') {
        throw errors.bitfieldOverflowType()
      }
      overflow = mode
      cursor += 2
      continue
    }

    if (sub === 'GET' && remaining >= 2) {
      const type = parseFieldType(input[cursor + 1])
      const offset = parseFieldOffset(
        input[cursor + 2],
        type.bits,
        protoMaxBulkLen,
        'read',
      )
      ops.push({ kind: 'GET', type, offset })
      cursor += 3
      continue
    }

    if ((sub === 'SET' || sub === 'INCRBY') && remaining >= 3) {
      const type = parseFieldType(input[cursor + 1])
      const offset = parseFieldOffset(
        input[cursor + 2],
        type.bits,
        protoMaxBulkLen,
        'write',
      )
      const operand = parseFieldValue(input[cursor + 3])
      ops.push({ kind: sub, type, offset, operand, overflow })
      cursor += 4
      continue
    }

    throw errors.syntax()
  }

  // BITFIELD_RO's GET-only restriction is a *second* pass in Redis, run only
  // once the whole list has parsed — so a malformed op is reported by its own
  // error first. Verified on 6.2.24 and 7.2.16: `BITFIELD_RO k SET u8 <over> 1`
  // answers the bit-offset error, `BITFIELD_RO k SET u99 0 1` the type error,
  // and `BITFIELD_RO k NOPE` a plain syntax error — only a well-formed non-GET
  // op reaches "BITFIELD_RO only supports the GET subcommand".
  if (readonly && ops.some(op => op.kind !== 'GET')) {
    throw errors.bitfieldRoGetOnly()
  }

  return ops
}

function readField(buf: Buffer, offset: number, type: FieldType): bigint {
  let value = 0n
  for (let i = 0; i < type.bits; i++) {
    value = (value << 1n) | BigInt(getBit(buf, offset + i))
  }
  if (type.signed && value & (1n << BigInt(type.bits - 1))) {
    value -= 1n << BigInt(type.bits)
  }
  return value
}

function writeField(
  buf: Buffer,
  offset: number,
  type: FieldType,
  value: bigint,
): void {
  const stored = value & ((1n << BigInt(type.bits)) - 1n)
  for (let i = 0; i < type.bits; i++) {
    const bit = Number((stored >> BigInt(type.bits - 1 - i)) & 1n)
    const bitIndex = offset + i
    const byteIndex = byteIndexOf(bitIndex)
    const mask = 1 << (7 - (bitIndex & 7))
    if (bit) {
      buf[byteIndex]! |= mask
    } else {
      buf[byteIndex]! &= ~mask
    }
  }
}

// Apply the overflow policy. Returns the value to store (and reply with), or
// null when an overflow occurs under FAIL.
function applyOverflow(
  value: bigint,
  type: FieldType,
  mode: Overflow,
): bigint | null {
  const min = type.signed ? -(1n << BigInt(type.bits - 1)) : 0n
  const max = type.signed
    ? (1n << BigInt(type.bits - 1)) - 1n
    : (1n << BigInt(type.bits)) - 1n

  if (value >= min && value <= max) {
    return value
  }
  if (mode === 'FAIL') {
    return null
  }
  if (mode === 'SAT') {
    return value > max ? max : min
  }
  // WRAP: modular reduction into [min, max].
  const range = 1n << BigInt(type.bits)
  return ((((value - min) % range) + range) % range) + min
}

/**
 * Validated here, not in the schema: a field offset is bounded by the live
 * `proto-max-bulk-len`, and the whole list is rejected before anything runs.
 */
const bitFieldOps = (args: BitFieldArgs, ctx: RedisExecutionContext) =>
  parseBitFieldOps(args.tokens, args.readonly, ctx.server.protoMaxBulkLen)

function executeBitField(
  args: BitFieldArgs,
  ctx: RedisExecutionContext,
): RedisResult {
  const ops = bitFieldOps(args, ctx)

  const existing = ensureStringOrMissing(ctx.db, args.key)
  const hasWrite = ops.some(op => op.kind !== 'GET')

  let buf = existing ? Buffer.from(existing) : Buffer.alloc(0)
  // Pre-grow once to fit every write op — Redis grows the key even for an op
  // that ultimately FAILs its overflow check.
  let maxBytes = buf.length
  for (const op of ops) {
    if (op.kind === 'GET') continue
    const need = Math.ceil((op.offset + op.type.bits) / 8)
    if (need > maxBytes) maxBytes = need
  }
  const resized = maxBytes > buf.length
  if (resized) {
    const grown = allocateBitmapBuffer(maxBytes)
    buf.copy(grown, 0)
    buf = grown
  }

  const results: RedisValue[] = []
  let changed = false
  for (const op of ops) {
    if (op.kind === 'GET') {
      results.push(RedisValue.integer(readField(buf, op.offset, op.type)))
      continue
    }
    if (op.kind === 'SET') {
      const old = readField(buf, op.offset, op.type)
      // An unsigned field takes the operand as a uint64, so a negative one is
      // past the maximum and SAT stores that, not 0 (redis@7.0.15
      // bitops.c:1196-1198).
      const operand = op.type.signed
        ? op.operand
        : BigInt.asUintN(64, op.operand)
      const next = applyOverflow(operand, op.type, op.overflow)
      if (next === null) {
        results.push(RedisValue.null())
        continue
      }
      writeField(buf, op.offset, op.type, next)
      changed ||= resized || old !== next
      results.push(RedisValue.integer(old))
    } else {
      const current = readField(buf, op.offset, op.type)
      const next = applyOverflow(current + op.operand, op.type, op.overflow)
      if (next === null) {
        results.push(RedisValue.null())
        continue
      }
      writeField(buf, op.offset, op.type, next)
      changed ||= resized || current !== next
      results.push(RedisValue.integer(next))
    }
  }

  const signalled =
    changed ||
    (hasWrite && !ctx.server.profile.has('bitmap.noop-write-unsignalled'))
  if (hasWrite) {
    // Nothing changed, or every op FAILed but the string was created or grown
    // for them: from Redis 7.0 it is stored all the same (as a raw string),
    // without a modified-key signal.
    ctx.db.setString(args.key, buf, {
      keepTtl: true,
      encoding: 'raw',
      unsignalled: !signalled,
    })
  }
  return RedisResult.create(RedisValue.array(results))
}

// Only the key is resolved here — Redis checks BITFIELD's arity before the
// command runs and everything else inside it, so the operation list is carried
// through as raw tokens and validated by `bitFieldOps`.
function bitFieldSchema(readonly: boolean): CommandSchema<BitFieldArgs> {
  return t.custom(
    { min: 1, keys: [0] },
    (input, index, ctx): { value: BitFieldArgs; nextIndex: number } => {
      const key = input[index]
      if (!key) {
        throw new WrongNumberOfArgumentsError(ctx.commandName)
      }
      return {
        value: { key, tokens: input.slice(index + 1), readonly },
        nextIndex: input.length,
      }
    },
  )
}

export const bitfieldCommand = defineCommand({
  name: 'bitfield',
  notifyEvent: 'setbit',
  rawKeys: bitfieldGetKeys,
  schema: bitFieldSchema(false),
  flags: ['write', 'denyoom'],
  keys: args => [args.key],
  checkBeforeLookup: bitFieldOps,
  execute: executeBitField,
})

export const bitfieldRoCommand = defineCommand({
  name: 'bitfield_ro',
  since: { redis: '6.2.0', valkey: '7.2.0' },
  schema: bitFieldSchema(true),
  flags: ['readonly', 'fast'],
  keys: args => [args.key],
  checkBeforeLookup: bitFieldOps,
  execute: executeBitField,
})

export const bitmapsCommands = [
  setbitCommand,
  getbitCommand,
  bitcountCommand,
  bitposCommand,
  bitopCommand,
  bitfieldCommand,
  bitfieldRoCommand,
]
